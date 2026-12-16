import csv
import json
import os
import random
import threading
import time
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# MicroPython-compatible timing helpers, with CPython fallbacks.
try:
    ticks_ms = time.ticks_ms
    ticks_diff = time.ticks_diff
    sleep_ms = time.sleep_ms
except AttributeError:
    def ticks_ms():
        return int(time.monotonic() * 1000)

    def ticks_diff(new, old):
        return new - old

    def sleep_ms(milliseconds):
        time.sleep(milliseconds / 1000)


FEATURE_NAMES = (
    'clock', 'alarms', 'heart_rate', 'spo2', 'steps', 'distance',
    'calories', 'activity', 'sleep', 'fall_detection', 'gps', 'sos',
    'weather', 'notifications', 'exercise_timer', 'dashboard',
)


class Feature:
    """Base class for smartwatch features."""
    def init(self, services, settings):
        self.services = services
        self.settings = settings

    def update(self, now_ms):
        pass

    def handle_event(self, event):
        pass

    def get_view(self):
        return {}

    def get_status(self):
        return {'ready': True, 'error': None}


class SmartWatch:
    """Cooperative scheduler and event router for the smartwatch."""

    def __init__(self, settings=None, event_limit=32, events_per_cycle=8,
                 display_interval_ms=500, clock=None, sleeper=None):
        if event_limit < 1 or events_per_cycle < 1 or display_interval_ms < 1:
            raise ValueError('Queue limits and display interval must be positive')

        self.settings = settings if settings is not None else {}
        self.state = {}
        self.services = {
            'state': self.state,
            'emit': self.emit,
            'publish': self.publish,
            'read': self.read
        }
        self.tasks = []
        self.features = {}
        self.events = []
        self.event_limit = event_limit
        self.events_per_cycle = events_per_cycle
        self.dropped_events = 0
        self.active_screen = None
        self.running = False
        self.initialized = False
        self._clock = clock or ticks_ms
        self._sleep = sleeper or sleep_ms
        self._display_interval = display_interval_ms
        self._last_display = None
        self.display_error = None

    def _register(self, name, component, interval_ms, kind):
        if self.initialized:
            raise RuntimeError('Register all components before initialize()')
        if interval_ms < 1:
            raise ValueError('Task interval must be positive')
        if name in self.services or name in self.features:
            raise ValueError('Duplicate or reserved name: ' + name)

        task = {
            'name': name, 'component': component, 'kind': kind,
            'interval': interval_ms, 'last': None, 'enabled': True,
            'error': None, 'max_duration_ms': 0, 'overruns': 0
        }
        self.tasks.append(task)
        return task

    def register_service(self, name, component, interval_ms=20):
        self._register(name, component, interval_ms, 'service')
        self.services[name] = component

    def register_feature(self, name, component, interval_ms=100):
        task = self._register(name, component, interval_ms, 'feature')
        self.features[name] = task
        if self.active_screen is None:
            self.active_screen = name

    def publish(self, name, value, unit='', valid=True, reason=None):
        self.state[name] = {
            'value': value if valid else None,
            'unit': unit,
            'timestamp_ms': self._clock(),
            'valid': bool(valid),
            'reason': reason
        }

    def read(self, name, max_age_ms=None):
        record = self.state.get(name)
        if record is None:
            return {
                'value': None, 'valid': False, 'reason': 'unavailable',
                'unit': '', 'timestamp_ms': None
            }

        result = dict(record)
        if max_age_ms is not None and ticks_diff(
                self._clock(), result['timestamp_ms']) > max_age_ms:
            result.update(value=None, valid=False, reason='stale')
        return result

    def emit(self, event):
        if not isinstance(event, dict) or 'type' not in event:
            raise ValueError('An event must be a dict containing type')
        if len(self.events) >= self.event_limit:
            self.dropped_events += 1
            return False

        item = dict(event)
        item.setdefault('timestamp_ms', self._clock())
        self.events.append(item)
        return True

    def _fail(self, task, error):
        task['enabled'] = False
        task['error'] = str(error)
        print('Component disabled:', task['name'], str(error))

    def initialize(self):
        if self.initialized:
            return
        self.initialized = True

        # Registration order matters: sensor is initialized before its feature.
        for task in self.tasks:
            try:
                task['component'].init(self.services, self.settings)
            except Exception as error:
                self._fail(task, error)

    def _navigate(self, direction):
        names = [
            name for name in self.features
            if self.features[name]['enabled']
        ]
        if not names:
            self.active_screen = None
            return

        index = names.index(self.active_screen) if self.active_screen in names else 0
        self.active_screen = names[(index + direction) % len(names)]

    def _dispatch_events(self):
        count = min(len(self.events), self.events_per_cycle)
        batch = self.events[:count]
        del self.events[:count]

        for event in batch:
            event_type = event['type']
            if event_type == 'NEXT_SCREEN':
                self._navigate(1)
            elif event_type == 'PREVIOUS_SCREEN':
                self._navigate(-1)
            elif event_type == 'OPEN_SCREEN':
                target = event.get('screen')
                if target in self.features and self.features[target]['enabled']:
                    self.active_screen = target
            elif event_type == 'STOP':
                self.stop()

            for task in self.tasks:
                handler = getattr(task['component'], 'handle_event', None)
                if task['enabled'] and handler is not None:
                    try:
                        handler(dict(event))
                    except Exception as error:
                        self._fail(task, error)

    def _render(self):
        display = self.services.get('display')
        if display is None or self.display_error is not None:
            return

        display_tasks = [t for t in self.tasks if t['name'] == 'display']
        if display_tasks and not display_tasks[0]['enabled']:
            return

        task = self.features.get(self.active_screen)
        view = {'message': 'No feature registered'}

        if task is not None:
            if task['enabled']:
                try:
                    view = task['component'].get_view()
                except Exception as error:
                    self._fail(task, error)
                    view = {'message': 'Feature unavailable', 'error': task['error']}
            else:
                view = {'message': 'Feature unavailable', 'error': task['error']}

        try:
            display.render(self.active_screen, view)
        except Exception as error:
            self.display_error = str(error)
            print('Display rendering disabled:', self.display_error)

    def step(self):
        self.initialize()

        for task in self.tasks:
            now = self._clock()
            if task['enabled'] and (
                    task['last'] is None or
                    ticks_diff(now, task['last']) >= task['interval']):
                task['last'] = now
                start = now
                try:
                    task['component'].update(now)
                except Exception as error:
                    self._fail(task, error)

                duration = ticks_diff(self._clock(), start)
                task['max_duration_ms'] = max(task['max_duration_ms'], duration)
                if duration > task['interval']:
                    task['overruns'] += 1

        self._dispatch_events()

        now = self._clock()
        if self._last_display is None or ticks_diff(
                now, self._last_display) >= self._display_interval:
            self._last_display = now
            self._render()

    def diagnostics(self):
        return {
            'tasks': {
                t['name']: {
                    'enabled': t['enabled'],
                    'error': t['error'],
                    'max_duration_ms': t['max_duration_ms'],
                    'overruns': t['overruns']
                } for t in self.tasks
            },
            'queued_events': len(self.events),
            'dropped_events': self.dropped_events,
            'display_error': self.display_error
        }

    def run(self, duration_ms=None, idle_ms=10):
        if idle_ms < 1 or (duration_ms is not None and duration_ms < 0):
            raise ValueError('Invalid run timing')

        start = self._clock()
        self.running = True
        try:
            while self.running:
                if duration_ms is not None and ticks_diff(
                        self._clock(), start) >= duration_ms:
                    break
                self.step()
                self._sleep(idle_ms)
        finally:
            self.running = False
            for task in reversed(self.tasks):
                shutdown = getattr(task['component'], 'shutdown', None)
                if shutdown is not None:
                    try:
                        shutdown()
                    except Exception as error:
                        print('Shutdown error:', task['name'], str(error))

    def stop(self):
        self.running = False


class HeartRateSensor:
    """
    Software sensor simulator.

    This class represents the sensor layer. Replace read_sensor_bpm() with
    hardware-specific code if a physical pulse sensor is added later.
    """

    def init(self, services, settings):
        self.services = services
        self.settings = settings
        self.current_bpm = float(settings.get('sensor_start_bpm', 74))
        self.minimum_bpm = int(settings.get('sensor_min_bpm', 55))
        self.maximum_bpm = int(settings.get('sensor_max_bpm', 115))
        self.noise = float(settings.get('sensor_noise', 2.0))

    def read_sensor_bpm(self):
        # Small changes make the simulated pulse look more natural than
        # completely unrelated random values on every update.
        self.current_bpm += random.uniform(-self.noise, self.noise)
        self.current_bpm = max(
            self.minimum_bpm,
            min(self.maximum_bpm, self.current_bpm)
        )
        return int(round(self.current_bpm))

    def update(self, now_ms):
        bpm = self.read_sensor_bpm()
        pulse_interval_ms = round(60000 / bpm) if bpm > 0 else None

        self.services['publish'](
            'heart_rate_sensor', bpm, 'bpm', valid=bpm > 0,
            reason=None if bpm > 0 else 'invalid_sensor_reading'
        )
        self.services['publish'](
            'pulse_interval', pulse_interval_ms, 'ms',
            valid=pulse_interval_ms is not None
        )

    def get_status(self):
        return {'ready': True, 'error': None}


class HeartRate(Feature):
    """Processes sensor readings, keeps history and creates alerts."""

    def init(self, services, settings):
        super().init(services, settings)

        self.bpm = None
        self.status = 'WAITING FOR SENSOR'
        self.history = []
        self.low_limit = int(settings.get('heart_rate_low_limit', 60))
        self.high_limit = int(settings.get('heart_rate_high_limit', 100))
        self.history_limit = int(settings.get('heart_rate_history_limit', 500))
        self.history_file = settings.get(
            'heart_rate_history_file', 'heart_rate_history.csv'
        )
        self.last_alert_status = None
        self._load_history()

    def _load_history(self):
        """Load earlier readings so they remain visible after restarting."""
        if not os.path.exists(self.history_file):
            return

        try:
            with open(self.history_file, 'r', newline='', encoding='utf-8') as file:
                reader = csv.DictReader(file)
                for row in reader:
                    try:
                        bpm = int(row['bpm'])
                        if 20 <= bpm <= 250:
                            self.history.append({
                                'time': row.get('time', ''),
                                'bpm': bpm,
                                'status': row.get('status', 'UNKNOWN')
                            })
                    except (KeyError, TypeError, ValueError):
                        continue

            self.history = self.history[-self.history_limit:]
        except (OSError, csv.Error) as error:
            print('Could not load heart-rate history:', error)

    def _save_reading(self, reading):
        file_exists = os.path.exists(self.history_file)
        try:
            with open(self.history_file, 'a', newline='', encoding='utf-8') as file:
                writer = csv.DictWriter(
                    file, fieldnames=['time', 'bpm', 'status']
                )
                if not file_exists or os.path.getsize(self.history_file) == 0:
                    writer.writeheader()
                writer.writerow(reading)
        except OSError as error:
            print('Could not save heart-rate reading:', error)

    def update(self, now_ms):
        sensor_reading = self.services['read'](
            'heart_rate_sensor', max_age_ms=3000
        )

        # Do not display zero or reuse an old sensor reading as a valid value.
        if not sensor_reading['valid'] or sensor_reading['value'] is None:
            self.bpm = None
            self.status = 'SENSOR UNAVAILABLE'
            return

        self.bpm = int(sensor_reading['value'])

        if self.bpm < self.low_limit:
            self.status = 'LOW'
        elif self.bpm > self.high_limit:
            self.status = 'HIGH'
        else:
            self.status = 'NORMAL'

        reading = {
            'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'bpm': self.bpm,
            'status': self.status
        }
        self.history.append(reading)
        self.history = self.history[-self.history_limit:]
        self._save_reading(reading)

        self.services['publish'](
            'heart_rate', self.bpm, 'bpm', valid=True
        )

        # Alert only when the status changes, avoiding repeated alert spam.
        if self.status != 'NORMAL' and self.status != self.last_alert_status:
            self.services['emit']({
                'type': 'HEART_RATE_ALERT',
                'bpm': self.bpm,
                'status': self.status
            })
        self.last_alert_status = self.status

    def get_view(self):
        values = [item['bpm'] for item in self.history]
        average = round(sum(values) / len(values), 1) if values else None

        return {
            'bpm': self.bpm,
            'unit': 'bpm',
            'status': self.status,
            'valid': self.bpm is not None,
            'history': self.history[-60:],
            'recent_history': self.history[-8:],
            'average': average,
            'minimum': min(values) if values else None,
            'maximum': max(values) if values else None,
            'total_readings': len(self.history),
            'low_limit': self.low_limit,
            'high_limit': self.high_limit,
            'message': 'Sensor-based heart-rate monitoring'
        }

    def get_status(self):
        return {
            'ready': True,
            'error': None,
            'bpm': self.bpm,
            'status': self.status,
            'history_count': len(self.history)
        }


class ConsoleDisplay(Feature):
    """
    Browser-based smartwatch dashboard.
    Keeps the original display component name so the SmartWatch framework
    and build_demo registration remain unchanged.
    """

    def init(self, services, settings):
        super().init(services, settings)
        self.host = settings.get('dashboard_host', '127.0.0.1')
        self.port = int(settings.get('dashboard_port', 8765))
        self.latest_view = {}
        self.latest_screen = 'heart_rate'
        self.lock = threading.Lock()

        display = self

        class DashboardHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path in ('/', '/index.html'):
                    page = display._html_page()
                    body = page.encode('utf-8')
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/html; charset=utf-8')
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif self.path == '/data':
                    with display.lock:
                        payload = {
                            'screen': display.latest_screen,
                            'view': display.latest_view,
                            'server_time': datetime.now().strftime(
                                '%a, %d %b %Y %I:%M:%S %p'
                            )
                        }
                    body = json.dumps(payload).encode('utf-8')
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Cache-Control', 'no-store')
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_error(404)

            def log_message(self, format, *args):
                # Keep the Terminal clean while the dashboard refreshes.
                return

        try:
            self.server = ThreadingHTTPServer(
                (self.host, self.port), DashboardHandler
            )
        except OSError as error:
            raise RuntimeError(
                'Could not start dashboard server at http://'
                + self.host + ':' + str(self.port)
                + '. Try another dashboard_port. Details: ' + str(error)
            )

        self.server_thread = threading.Thread(
            target=self.server.serve_forever, daemon=True
        )
        self.server_thread.start()
        self.url = 'http://' + self.host + ':' + str(self.port)
        print('Smartwatch dashboard:', self.url)
        if settings.get('open_dashboard', True):
            threading.Timer(
                1.0, lambda: webbrowser.open(self.url)
            ).start()

    def render(self, screen, view):
        with self.lock:
            self.latest_screen = screen or 'heart_rate'
            self.latest_view = view if isinstance(view, dict) else {}

    def _html_page(self):
        return r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SmartWatch | Heart Rate</title>
<style>
:root{color-scheme:dark;--bg:#080d18;--panel:#111b2b;--line:#26364e;
--muted:#91a4c0;--white:#f4f7fc;--pink:#ff526b;--green:#55d6a5;
--amber:#ffb45c;--blue:#6cb6ff}
*{box-sizing:border-box}
body{margin:0;background:radial-gradient(circle at 50% -20%,#1b2b45 0,#080d18 55%);
color:var(--white);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
main{max-width:1120px;margin:auto;padding:28px 22px 36px}
header{display:flex;justify-content:space-between;align-items:center;color:var(--muted);
font-size:13px;letter-spacing:1.5px;margin-bottom:22px}
.panel{background:linear-gradient(145deg,#131f31,#0f1928);border:1px solid var(--line);
border-radius:20px;padding:22px;box-shadow:0 12px 35px #0004}
.hero{display:flex;align-items:center;gap:28px;min-height:220px}
.heart{font-size:76px;color:var(--pink);text-shadow:0 0 28px #ff526b66;
animation:beat 1s infinite;line-height:1}
@keyframes beat{0%,100%{transform:scale(1)}15%{transform:scale(1.14)}30%{transform:scale(1)}}
.label{font-size:12px;color:var(--muted);letter-spacing:1.5px;font-weight:700}
.reading{font-size:clamp(64px,10vw,90px);font-weight:750;line-height:1.05;margin:8px 0}
.unit{font-size:15px;color:var(--muted);margin-left:8px}
.status{display:inline-block;padding:8px 15px;border-radius:20px;background:#1b2a3d;
font-size:12px;font-weight:800;letter-spacing:1px;color:var(--green)}
.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:15px;margin:16px 0}
.stat strong{display:block;font-size:30px;margin-top:12px}
.stat small{color:var(--muted)}
.lower{display:grid;grid-template-columns:1.4fr 1fr;gap:16px}
canvas{width:100%;height:260px;display:block;margin-top:12px}
table{width:100%;border-collapse:collapse;margin-top:14px;font-size:13px}
th{text-align:left;color:var(--muted);font-size:10px;letter-spacing:1px}
td,th{padding:11px 5px;border-bottom:1px solid #263449}
td:nth-child(2){font-weight:700}
footer{display:flex;justify-content:space-between;color:#71839d;font-size:11px;margin-top:15px}
@media(max-width:720px){.hero{gap:15px}.heart{font-size:55px}.stats{gap:8px}
.stat{padding:15px}.lower{grid-template-columns:1fr}main{padding:18px 12px}}
</style>
</head>
<body>
<main>
<header><b>SMARTWATCH · HEART RATE</b><span id="clock">Connecting…</span></header>
<section class="panel hero">
  <div class="heart">♥</div>
  <div>
    <div class="label">LIVE HEART RATE</div>
    <div><span class="reading" id="bpm">--</span><span class="unit">BPM</span></div>
    <span class="status" id="status">WAITING FOR SENSOR</span>
    <p style="color:var(--muted);font-size:13px">Software-simulated pulse sensor reading</p>
  </div>
</section>
<section class="stats">
  <div class="panel stat"><span class="label">AVERAGE</span><strong id="average">--</strong><small>BPM</small></div>
  <div class="panel stat"><span class="label">MINIMUM</span><strong id="minimum">--</strong><small>BPM</small></div>
  <div class="panel stat"><span class="label">MAXIMUM</span><strong id="maximum">--</strong><small>BPM</small></div>
</section>
<section class="lower">
  <div class="panel"><div class="label">HEART RATE HISTORY</div><canvas id="graph" width="700" height="300"></canvas></div>
  <div class="panel"><div class="label">PREVIOUS READINGS</div>
    <table><thead><tr><th>TIME</th><th>BPM</th><th>STATUS</th></tr></thead>
    <tbody id="history"><tr><td colspan="3">Waiting for readings…</td></tr></tbody></table>
  </div>
</section>
<footer><span>Heart-rate readings are simulated for this software demonstration.</span>
<span id="count">Saved readings: 0</span></footer>
</main>
<script>
const $=id=>document.getElementById(id);
function drawGraph(items){
 const c=$('graph'),ctx=c.getContext('2d'),w=c.width,h=c.height;
 ctx.clearRect(0,0,w,h);ctx.font='12px sans-serif';
 [50,75,100,125].forEach(v=>{
  const y=h-25-(v-40)/100*(h-50);
  ctx.strokeStyle='#263449';ctx.setLineDash([5,6]);ctx.beginPath();
  ctx.moveTo(42,y);ctx.lineTo(w-8,y);ctx.stroke();ctx.setLineDash([]);
  ctx.fillStyle='#71839d';ctx.fillText(v,5,y+4);
 });
 const values=items.slice(-60);
 if(!values.length)return;
 ctx.beginPath();ctx.strokeStyle='#ff526b';ctx.lineWidth=4;ctx.lineJoin='round';
 values.forEach((item,i)=>{
  const x=42+i*(w-55)/Math.max(1,values.length-1);
  const bpm=Math.max(40,Math.min(140,Number(item.bpm)));
  const y=h-25-(bpm-40)/100*(h-50);
  if(i===0)ctx.moveTo(x,y);else ctx.lineTo(x,y);
 });
 ctx.stroke();
}
function update(data){
 const v=data.view||{},items=v.history||[];
 $('clock').textContent=data.server_time||'';
 $('bpm').textContent=v.bpm==null?'--':v.bpm;
 $('status').textContent=v.status||'WAITING FOR SENSOR';
 $('status').style.color=v.status==='NORMAL'?'#55d6a5':
  (v.status==='LOW'||v.status==='HIGH'?'#ffb45c':'#91a4c0');
 $('average').textContent=v.average??'--';
 $('minimum').textContent=v.minimum??'--';
 $('maximum').textContent=v.maximum??'--';
 $('count').textContent='Saved readings: '+(v.total_readings||0);
 drawGraph(items);
 const rows=items.slice(-7).reverse();
 $('history').innerHTML=rows.length?rows.map(r=>{
  const time=(r.time||'').slice(-8);
  const color=r.status==='NORMAL'?'#55d6a5':'#ffb45c';
  return `<tr><td>${time}</td><td>${r.bpm}</td><td style="color:${color}">${r.status}</td></tr>`;
 }).join(''):'<tr><td colspan="3">No previous readings yet</td></tr>';
}
async function refresh(){
 try{const response=await fetch('/data',{cache:'no-store'});update(await response.json());}
 catch(e){$('status').textContent='RECONNECTING…';}
}
refresh();setInterval(refresh,1000);
</script>
</body></html>"""

    def shutdown(self):
        server = getattr(self, 'server', None)
        if server is not None:
            server.shutdown()
            server.server_close()
            self.server = None
            print('Smartwatch dashboard server stopped.')


class MockSteps(Feature):
    def init(self, services, settings):
        super().init(services, settings)
        self.count = 0

    def update(self, now_ms):
        self.count += 1
        self.services['publish']('steps', self.count, 'steps')

    def get_view(self):
        return self.services['read']('steps', 2000)


class Distance(Feature):
    def update(self, now_ms):
        steps = self.services['read']('steps', 2000)
        length = self.settings.get('step_length_m')
        valid = (
            steps['valid'] and
            isinstance(length, (int, float)) and length > 0
        )
        value = steps['value'] * length if valid else None
        self.services['publish'](
            'distance', value, 'm', valid,
            None if valid else 'steps_or_calibration_unavailable'
        )

    def get_view(self):
        return self.services['read']('distance', 2000)


def build_demo():
    watch = SmartWatch(
        settings={
            'step_length_m': 0.65,
            'heart_rate_low_limit': 60,
            'heart_rate_high_limit': 100,
            'heart_rate_history_limit': 500,
            'heart_rate_history_file': 'heart_rate_history.csv',
            'sensor_start_bpm': 74
        },
        display_interval_ms=500
    )

    display = ConsoleDisplay()
    watch.register_service('display', display, 50)
    watch.register_service('heart_rate_sensor', HeartRateSensor(), 1000)
    watch.register_feature('heart_rate', HeartRate(), 1000)
    watch.register_feature('steps', MockSteps(), 1000)
    watch.register_feature('distance', Distance(), 200)

    display.watch = watch
    watch.emit({'type': 'OPEN_SCREEN', 'screen': 'heart_rate'})
    return watch


if __name__ == '__main__':
    watch = build_demo()
    try:
        # The dashboard opens in your browser. Press Ctrl+C in Terminal to stop.
        watch.run()
    except KeyboardInterrupt:
        watch.stop()

    print('\nSMARTWATCH DIAGNOSTICS')
    print(watch.diagnostics())
