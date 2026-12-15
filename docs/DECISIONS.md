
## 2026-12-15 · "My location" on the Alerts page: browser GPS plus a town list
The Alerts page answers "is there frost where I am?": the user's position goes to the nearest of the 969
stations (haversine, `dashboard/locate.py`), the map zooms on it and a card shows the distance and that
station's latest alert. Two ways in, because each one fails somewhere the other does not:
- **Browser GPS** (`streamlit-js-eval`, the browser Geolocation API): exact on a phone, but on a laptop it is
  Wi-Fi based (often ±1–5 km), it needs the user's permission and a secure page (`localhost` or HTTPS; a LAN
  address such as `http://192.168.x.x` is refused by the browser), and some browsers refuse it outright.
- **Town list** (26 towns, all 16 governorates, centres ±1 km): always works, offline too, so it is the one to
  use in the live demo. A test checks that each town's nearest station is within 2.5 km and in its governorate.
The position stays in the browser session; nothing is written to MongoDB.
