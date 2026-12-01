from confluent_kafka import Producer
import json
import time
import random
from datetime import datetime, timezone

TICK_INTERVAL_SECONDS = 5

producer = Producer({
    'bootstrap.servers': 'localhost:9092',
    'enable.idempotence': True, # ensure no duplicate messages
    'acks': 'all'
})

def delivery_report(err, msg):
    if err is not None:
        print(f' Delivery failed for {msg.key().decode("utf-8")}: {err}')
        
# Most of the fleet is healthy. A few vehicles carry a fault profile so the
# reliability ranking has real differences to find:
#   hot_motor     cooling problem, motor runs ~45°C hotter than normal
#   weak_battery  degraded pack, drains faster and only charges to 40%
#   aggressive    driven hard, frequent overspeed events
VEHICLE_PROFILES = {
    'V003': 'hot_motor',
    'V005': 'aggressive',
    'V007': 'weak_battery',
}

AMBIENT_TEMP_C = 30


class Vehicle:
    def __init__(self, vehicle_id, profile='normal'):
        self.vehicle_id = vehicle_id
        self.profile = profile
        self.state = 'driving'               # driving, parked, charging
        self.cruise_speed = random.uniform(45, 75)
        self.speed = self.cruise_speed
        self.battery = random.uniform(60, 95)
        self.motor_temp = random.uniform(35, 50)
        self.lat = 41.8781 + random.uniform(-0.05, 0.05)
        self.lon = -87.6298 + random.uniform(-0.05, 0.05)
        self.charge_state = 'discharging'
        self.odometer_km = 0.0
        self.cumulative_charge_pct = 0.0

        # Profile-specific behavior
        self.consumption_pct_per_km = 0.4 if profile == 'weak_battery' else 0.2
        self.charge_target = 40 if profile == 'weak_battery' else 90
        self.charge_trigger = 5 if profile == 'weak_battery' else 20
        self.temp_offset = 45 if profile == 'hot_motor' else 0
        self.overspeed_prob = 0.01 if profile == 'aggressive' else 0.0005
        self.overheat_prob = 0.01 if profile == 'hot_motor' else 0.0005
        self.drain_spike_prob = 0.003 if profile == 'weak_battery' else 0.0003

    def _update_state(self):
        if self.state == 'driving':
            if self.battery < self.charge_trigger:
                self.state = 'charging'
            elif random.random() < 0.002:     # trips average ~40 minutes
                self.state = 'parked'
        elif self.state == 'parked':
            if self.battery < self.charge_trigger + 10:
                self.state = 'charging'
            elif random.random() < 0.0015:    # stops average ~55 minutes
                self.state = 'driving'
                self.cruise_speed = random.uniform(45, 75)
        elif self.state == 'charging':
            if self.battery >= self.charge_target:
                self.state = 'parked'

    def update(self):
        prev_battery = self.battery
        self._update_state()

        if self.state == 'driving':
            # Speed drifts around the trip's cruise speed instead of wandering off
            self.speed += 0.1 * (self.cruise_speed - self.speed) + random.uniform(-3, 3)
            self.speed = max(0, min(140, self.speed))
            distance = self.speed * (TICK_INTERVAL_SECONDS / 3600)
            self.battery -= distance * self.consumption_pct_per_km
            self.lat += random.uniform(-0.001, 0.001)
            self.lon += random.uniform(-0.001, 0.001)
        else:
            self.speed = 0
            if self.state == 'charging':
                self.battery += random.uniform(0.06, 0.1)   # ~1 hour from 20% to 90%

        # Motor temperature moves toward a target set by load, plus any cooling fault
        target_temp = AMBIENT_TEMP_C + self.speed * 0.25 + self.temp_offset
        self.motor_temp += 0.05 * (target_temp - self.motor_temp) + random.uniform(-0.5, 0.5)

        # Sudden battery loss is a real drop, so it carries forward
        if self.state == 'driving' and random.random() < self.drain_spike_prob:
            self.battery -= random.uniform(6, 15)

        self.battery = max(0, min(100, self.battery))

        if self.state == 'charging':
            self.charge_state = 'charging'
        elif self.state == 'parked':
            self.charge_state = 'idle'
        else:
            self.charge_state = 'discharging'

        # Odometer: distance covered this tick, based on current speed and elapsed time
        self.odometer_km += self.speed * (TICK_INTERVAL_SECONDS / 3600)

        # Cumulative charge throughput: only counts increases in battery
        battery_gain = self.battery - prev_battery
        if battery_gain > 0:
            self.cumulative_charge_pct += battery_gain

    def generate_telemetry(self):
        self.update()

        # Speed and temperature spikes are one-off readings, not a new normal,
        # so they are applied to what gets reported without changing the vehicle's state
        speed = self.speed
        motor_temp = self.motor_temp
        if self.state == 'driving' and random.random() < self.overspeed_prob:
            speed = random.uniform(205, 250)
        if self.state == 'driving' and random.random() < self.overheat_prob:
            motor_temp = random.uniform(88, 110)

        return {
            'vehicle_id': self.vehicle_id,
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'speed_kmh': round(speed, 1),
            'battery_pct': round(self.battery, 1),
            'motor_temp_c': round(motor_temp, 1),
            'lat': round(self.lat, 6),
            'lon': round(self.lon, 6),
            'charge_state': self.charge_state,
            'odometer_km': round(self.odometer_km, 4),
            'cumulative_charge_pct': round(self.cumulative_charge_pct, 2)
        }


if __name__ == '__main__':
    topic = 'fleet-telemetry-raw'
    vehicles = [Vehicle(f'V{i+1:03d}', VEHICLE_PROFILES.get(f'V{i+1:03d}', 'normal'))
                for i in range(10)]
    
    print(f'Starting fleet simulator = {len(vehicles)} vehicles')
    print(f'Producing to topic: {topic}')
    print('Press Ctrl+C to stop\n')
    
    message_count = 0
    
    try:
        while True:
            for vehicle in vehicles:
                telemetry = vehicle.generate_telemetry()
                
                producer.produce(
                    topic,
                    key=telemetry['vehicle_id'],
                    value=json.dumps(telemetry),
                    callback=delivery_report
                )
                
                message_count += 1
            
            producer.poll(0)
            
            print(f'[{datetime.now().strftime("%H:%M:%S")}] '
                  f'Produced {message_count} total messages '
                  f'({len(vehicles)} every {TICK_INTERVAL_SECONDS}s)')

            time.sleep(TICK_INTERVAL_SECONDS)
            
    except KeyboardInterrupt:
        print(f'\nStopping simulator. Total messages produced: {message_count}')
        
    finally:
        producer.flush()
        print("Producer flushed and closed.")