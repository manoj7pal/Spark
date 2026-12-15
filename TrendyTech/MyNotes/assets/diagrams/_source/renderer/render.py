import sys, json, os, threading, http.server, functools, socketserver
from playwright.sync_api import sync_playwright
import os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # _source/
A = os.path.join(ROOT, "a"); os.makedirs(A, exist_ok=True)
for name, tgt in (("excalidraw-assets", "node_modules/@excalidraw/excalidraw/dist/excalidraw-assets"), ("dist", "node_modules/@excalidraw/excalidraw/dist")):
    if not os.path.exists(os.path.join(A, name)):
        os.symlink(os.path.join(ROOT, tgt), os.path.join(A, name))
CHROME = os.environ.get("CHROME")  # optional path to Chrome; default = playwright's chromium
class Q(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
socketserver.ThreadingTCPServer.daemon_threads = True
srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), functools.partial(Q, directory=ROOT))
port = srv.server_address[1]
threading.Thread(target=srv.serve_forever, daemon=True).start()
files = sys.argv[1:]
with sync_playwright() as p:
    b = p.chromium.launch(executable_path=CHROME) if CHROME else p.chromium.launch()
    pg = b.new_page(device_scale_factor=2, viewport={"width": 1400, "height": 900})
    errs = []
    pg.on("pageerror", lambda e: errs.append(str(e)))
    pg.goto(f"http://127.0.0.1:{port}/renderer/index.html")
    pg.wait_for_function("window.ExcalidrawLib !== undefined")
    for f in files:
        data = json.load(open(f))
        svg = pg.evaluate("""async (data) => {
          const L = window.ExcalidrawLib;
          await document.fonts.load('20px Virgil');
          const els = L.restoreElements(data.elements, null, {refreshDimensions: true, repairBindings: true});
          const svg = await L.exportToSvg({elements: els, appState: {exportBackground: true, viewBackgroundColor: '#ffffff', exportWithDarkMode: false, exportEmbedScene: false}, files: {}, exportPadding: 24});
          const out = document.getElementById('out'); out.innerHTML = ''; out.appendChild(svg);
          await document.fonts.ready;
          return new XMLSerializer().serializeToString(svg);
        }""", data)
        base = f[:-len(".excalidraw")]
        open(base + ".svg", "w").write(svg)
        pg.locator("#out svg").screenshot(path=base + ".png")
        print("rendered", os.path.basename(base))
    if errs: print("PAGE ERRORS:", errs[:3])
    b.close()
srv.shutdown()
