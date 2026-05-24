# NeonStream ⚡

Real-time ma'lumot oqimi bilan kuchli ishlash kutubxonasi.

## Kalit so'zlar
`stream`, `realtime`, `push`, `pull`, `subscribe`, `pipe`, `buffer`, `generator`, `async`, `live`

## O'rnatish
```bash
pip install https://github.com/SuhoPro777/NeonStream.git
```

## Ishlatish

```python
from NeonStream import NeonStream
import time

stream = NeonStream(buffer_size=500)

# Ma'lumot qo'shish
stream.push({"event": "click", "x": 100, "y": 200})

# Subscribe
def on_data(data):
    print(f"Yangi ma'lumot: {data}")

stream.subscribe(on_data)

# Pipe orqali filtrlash
filtered = stream.pipe(lambda x: x if x.get("event") == "click" else None)

# Generator sifatida ishlatish
for item in stream.generator():
    print(item)
```

## Real misol

```python
from NeonStream import NeonStream
import random, time

stream = NeonStream(buffer_size=100)

# Sensor ma'lumotlarini real-time stream qilish
def sensor_data():
    return {"temp": random.uniform(20, 40), "time": time.time()}

stream.stream(source=sensor_data, interval=0.5)

# Isitish ogohlantirishi
def check_temp(data):
    if data["temp"] > 35:
        print(f"⚠️ Harorat yuqori: {data['temp']:.1f}°C")

stream.subscribe(check_temp)
time.sleep(5)
stream.stop()
```
