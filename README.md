# Prismix Live

A single-file, browser-based VJ mixer: layered clips with blend modes, effects, a timeline, a media pool, output windows, and OSC control.

## Run

```
python -m http.server 8765
```

Then open http://localhost:8765/prismix-live.html

## OSC (optional)

Browsers cannot send UDP, so `osc-bridge.py` relays between the page (WebSocket, port 8090) and OSC devices or Resolume Arena:

```
python osc-bridge.py --in 8000 --out 192.168.1.50:9000 --arena 192.168.1.20:7000
```

Run `python osc-bridge.py --help` for all options.
