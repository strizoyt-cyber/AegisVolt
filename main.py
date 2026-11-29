"""AegisVolt - real-time EV battery protection on Condense.
Reads vitality_ev_raw -> evaluates protection rules per vehicle -> writes vitality_ev_alerts,
and serves a live dashboard (enable 'Expose HTTPS Server' in the app, port = PORT env, default 8080).
"""
import os, json, time, threading, random
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RAW = os.getenv("RAW_TOPIC", "vitality_ev_raw")
ALERTS = os.getenv("ALERT_TOPIC", "vitality_ev_alerts")
GROUP = os.getenv("GROUP_ID", "vitality_aegisvolt")  # must start with your allowed prefix
PORT = int(os.getenv("PORT", "8080"))
DEMO_FAULTS = os.getenv("DEMO_FAULTS", "1") == "1"   # inject synthetic faults so the demo shows protection firing
FAULT_EVERY, FAULT_LEN = 45, 30                       # seconds

# (WARN, DERATE, CUTOFF) thresholds - tune after watching the real data
TH = dict(
    temp_max=(45, 52, 60),            # deg C
    temp_rise=(3, 6, 10),             # deg C per minute (over ~60s window)
    temp_spread=(8, 12, 18),          # deg C between hottest and coldest cell
    cell_v_hi=(4.18, 4.22, 4.28),     # V
    cell_v_lo=(3.20, 3.00, 2.80),     # V
    cell_delta=(0.10, 0.20, 0.35),    # V imbalance
    current=(250, 320, 400),          # A, absolute
    coolant_dt=(15, 22, 30),          # deg C outlet - inlet
    soc_lo=(10, 5, 2),                # %
)
STATES = ["OK", "WARN", "DERATE", "CUTOFF"]
ACTIONS = {
    "OK": "Normal operation",
    "WARN": "Notify driver, increase monitoring",
    "DERATE": "Limit power to 50%, restrict charge rate",
    "CUTOFF": "Open contactors, stop charging, request service",
}

lock = threading.Lock()
latest, alerts = {}, deque(maxlen=200)
hist, last_state, last_pub = {}, {}, {}
fault = {"asset": None, "kind": None, "t0": 0, "next": time.time() + 20}


def hi(val, th):  # severity when higher is worse
    return 3 if val >= th[2] else 2 if val >= th[1] else 1 if val >= th[0] else 0


def lo(val, th):  # severity when lower is worse
    return 3 if val <= th[2] else 2 if val <= th[1] else 1 if val <= th[0] else 0


def inject(m):
    """Synthetic fault injection (clearly flagged in output). Sandbox data only."""
    if not DEMO_FAULTS:
        return None
    now, a = time.time(), m["asset_id"]
    if fault["asset"] is None and now >= fault["next"]:
        fault.update(asset=a, kind=random.choice(["overheat", "cold_charge", "imbalance", "overvoltage"]), t0=now)
    if fault["asset"] != a:
        return None
    el = now - fault["t0"]
    if el > FAULT_LEN:
        fault.update(asset=None, kind=None, next=now + FAULT_EVERY)
        return None
    b, c = m["battery"], m["charging"]
    k = fault["kind"]
    if k == "overheat":
        b["cell_temp_max_c"] += el * 1.0
    elif k == "cold_charge":
        c["is_charging"], c["charging_power_kw"] = True, 40
        b["cell_temp_min_c"] = -3.0
    elif k == "imbalance":
        b["cell_voltage_min"] -= 0.28
    elif k == "overvoltage":
        b["cell_voltage_max"] = 4.24
    return k


def evaluate(m):
    """Return list of (severity, rule, detail)."""
    a, b, c = m["asset_id"], m["battery"], m["charging"]
    cool = m.get("cooling") or {}
    tmax, tmin = b["cell_temp_max_c"], b["cell_temp_min_c"]
    vmax, vmin = b["cell_voltage_max"], b["cell_voltage_min"]
    soc, cur = b["state_of_charge_pct"], abs(b["battery_current_amp"])
    out = []

    def add(sev, rule, detail):
        if sev:
            out.append((sev, rule, detail))

    add(hi(tmax, TH["temp_max"]), "over_temperature", f"hottest cell {tmax:.1f} C")
    add(hi(tmax - tmin, TH["temp_spread"]), "thermal_spread", f"cell temp spread {tmax - tmin:.1f} C")
    add(hi(vmax, TH["cell_v_hi"]), "cell_overvoltage", f"max cell {vmax:.3f} V")
    add(lo(vmin, TH["cell_v_lo"]), "cell_undervoltage", f"min cell {vmin:.3f} V")
    add(hi(vmax - vmin, TH["cell_delta"]), "cell_imbalance", f"cell delta {vmax - vmin:.3f} V")
    add(hi(cur, TH["current"]), "over_current", f"pack current {cur:.0f} A")
    add(lo(soc, TH["soc_lo"]), "low_soc", f"SoC {soc:.1f}%")
    if cool.get("battery_coolant_outlet_temp_c") is not None:
        d = cool["battery_coolant_outlet_temp_c"] - cool["battery_coolant_inlet_temp_c"]
        add(hi(d, TH["coolant_dt"]), "cooling_stress", f"coolant rise {d:.1f} C")

    # thermal runaway precursor: temperature rise rate over ~60 s
    now = time.time()
    h = hist.setdefault(a, deque())
    h.append((now, tmax))
    while h and now - h[0][0] > 60:
        h.popleft()
    span = now - h[0][0]
    if span >= 15:
        rate = (tmax - h[0][1]) / (span / 60)
        add(hi(rate, TH["temp_rise"]), "thermal_runaway_risk", f"temp rising {rate:.1f} C/min")

    # charging protection
    if c.get("is_charging"):
        if tmin < 0:
            add(3, "cold_charging", f"charging with cell at {tmin:.1f} C (lithium plating risk)")
        elif tmin < 5:
            add(2, "cold_charging", f"charging with cell at {tmin:.1f} C")
        if soc > 90 and (c.get("charging_power_kw") or 0) > 22:
            add(1, "fast_charge_high_soc", f"{c['charging_power_kw']} kW at {soc:.0f}% SoC")
        if soc >= 98:
            add(2, "overcharge", f"SoC {soc:.1f}% while charging")
    return out


def process(m, producer):
    a = m["asset_id"]
    kind = inject(m)
    trig = evaluate(m)
    sev = max([t[0] for t in trig], default=0)
    state, b = STATES[sev], m["battery"]
    snap = dict(soc=b["state_of_charge_pct"], voltage=b["battery_voltage"], current=b["battery_current_amp"],
                temp_max=b["cell_temp_max_c"], temp_min=b["cell_temp_min_c"],
                cell_delta=round(b["cell_voltage_max"] - b["cell_voltage_min"], 3), charging=m["charging"]["is_charging"])
    row = dict(asset_id=a, model=m.get("make_model"), ts=m["timestamp"], state=state, action=ACTIONS[state],
               triggers=[dict(severity=STATES[s], rule=r, detail=d) for s, r, d in trig],
               snapshot=snap, simulated_fault=kind)
    now = time.time()
    changed = last_state.get(a) != state
    with lock:
        latest[a] = row
        publish = (state != "OK" and (changed or now - last_pub.get(a, 0) > 10)) or (changed and a in last_state)
        if publish:
            alerts.append(row)
    if publish:
        last_pub[a] = now
        producer.produce(ALERTS, key=a, value=json.dumps(row))
        producer.poll(0)
    last_state[a] = state


PAGE = """<!doctype html><html><head><meta charset="utf-8"><title>AegisVolt</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
:root{--bg:#fff;--fg:#111;--mut:#666;--card:#f4f4f6;--b:#ddd}
@media(prefers-color-scheme:dark){:root{--bg:#14151a;--fg:#eee;--mut:#999;--card:#1e2028;--b:#333}}
body{margin:0;padding:16px;font-family:system-ui,sans-serif;background:var(--bg);color:var(--fg)}
h1{font-size:20px;margin:0 0 4px}.s{color:var(--mut);font-size:13px;margin-bottom:14px}
.g{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:10px}
.c{background:var(--card);border:1px solid var(--b);border-radius:10px;padding:12px}
.badge{float:right;padding:2px 9px;border-radius:99px;font-size:12px;font-weight:600;color:#fff}
.OK{background:#2e9e5b}.WARN{background:#d49a00}.DERATE{background:#e0661a}.CUTOFF{background:#d32f2f}
.m{display:flex;justify-content:space-between;font-size:13px;margin-top:5px}.m span:first-child{color:var(--mut)}
.t{font-size:12px;margin-top:8px;color:var(--mut)}h2{font-size:15px;margin:20px 0 8px}
.a{border-left:4px solid;padding:6px 10px;margin-bottom:6px;background:var(--card);font-size:13px;border-radius:0 6px 6px 0}
.a.WARN{border-color:#d49a00}.a.DERATE{border-color:#e0661a}.a.CUTOFF{border-color:#d32f2f}.a.OK{border-color:#2e9e5b}
</style></head><body><h1>AegisVolt - Battery Protection</h1>
<div class="s">Live from Condense pipeline: vitality_ev_raw to vitality_ev_alerts</div>
<div class="g" id="g"></div><h2>Alert feed</h2><div id="f"></div>
<script>
const f1=x=>(+x).toFixed(1);
async function tick(){try{const r=await (await fetch('api/state')).json();
g.innerHTML=r.assets.map(a=>{const s=a.snapshot;return `<div class="c"><span class="badge ${a.state}">${a.state}</span><b>${a.asset_id}</b>
<div class="s" style="margin:2px 0 6px">${a.model||''}</div>
<div class="m"><span>SoC</span><span>${f1(s.soc)}%</span></div>
<div class="m"><span>Pack voltage</span><span>${f1(s.voltage)} V</span></div>
<div class="m"><span>Cell temp max</span><span>${f1(s.temp_max)} C</span></div>
<div class="m"><span>Cell delta</span><span>${(+s.cell_delta).toFixed(3)} V</span></div>
<div class="m"><span>Charging</span><span>${s.charging?'yes':'no'}</span></div>
<div class="t">${a.state=='OK'?'All checks passing':a.triggers.map(t=>t.detail).join(' | ')}</div>
<div class="t"><b>${a.action}</b></div></div>`}).join('');
f.innerHTML=r.alerts.map(a=>`<div class="a ${a.state}"><b>${a.asset_id}</b> ${a.state}${a.simulated_fault?' (simulated '+a.simulated_fault+')':''}: ${a.triggers.map(t=>t.rule+' - '+t.detail).join('; ')||'recovered'}</div>`).join('')}catch(e){}}
setInterval(tick,1000);tick();
</script></body></html>"""


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        if self.path.startswith("/api/state"):
            with lock:
                body = json.dumps(dict(assets=sorted(latest.values(), key=lambda r: r["asset_id"]),
                                       alerts=list(alerts)[-40:][::-1])).encode()
            ctype = "application/json"
        else:
            body, ctype = PAGE.encode(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def kafka_conf():
    c = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]}
    if os.getenv("KAFKA_USERNAME"):
        c.update({"security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
                  "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
                  "sasl.username": os.environ["KAFKA_USERNAME"], "sasl.password": os.environ["KAFKA_PASSWORD"]})
    return c


def main():
    from confluent_kafka import Consumer, Producer
    threading.Thread(target=lambda: ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever(), daemon=True).start()
    producer = Producer(kafka_conf())
    consumer = Consumer({**kafka_conf(), "group.id": GROUP, "auto.offset.reset": "latest"})
    consumer.subscribe([RAW])
    print("AegisVolt running; dashboard on port", PORT, flush=True)
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            process(json.loads(msg.value()), producer)
        except Exception as e:
            print("bad message:", e, flush=True)


if __name__ == "__main__":
    main()