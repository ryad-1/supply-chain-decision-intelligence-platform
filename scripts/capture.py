import json, tempfile, subprocess, time, base64, websocket
from pathlib import Path
from urllib.request import urlopen
edge = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    process=subprocess.Popen([edge,"--headless=new","--disable-gpu","--disable-background-networking","--no-first-run","--disable-sync","--remote-debugging-port=0","--user-data-dir="+tmp,"about:blank"],creationflags=subprocess.CREATE_NO_WINDOW,stderr=subprocess.DEVNULL,stdout=subprocess.DEVNULL)
    try:
        path=Path(tmp)/"DevToolsActivePort"
        for _ in range(50):
            if path.exists(): break
            time.sleep(.3)
        port=path.read_text().splitlines()[0]
        tabs=json.load(urlopen(f"http://127.0.0.1:{port}/json/list"))
        ws=websocket.create_connection(next(t["webSocketDebuggerUrl"] for t in tabs if t["type"]=="page"),suppress_origin=True,timeout=30)
        def call(method,**params):
            ws.send(json.dumps(dict(id=1,method=method,params=params)))
            while True:
                msg=json.loads(ws.recv())
                if "id" in msg: return msg["result"]
        def evaluate(expr):
            return call("Runtime.evaluate",expression=expr,returnByValue=True,awaitPromise=True)["result"].get("value")
        call("Emulation.setDeviceMetricsOverride",width=1520,height=890,deviceScaleFactor=1,mobile=False)
        import sys
        dest=Path("docs/report/screens")
        dest.mkdir(parents=True,exist_ok=True)
        sup=sys.argv[1].isdigit()
        if sup:
            auth=Path("dashboards/superset.py").read_text(encoding='utf8').split("def api(")[0]
            # Create a new local test session exclusively for these visual checks.
            auth+="\nprint('QA='+client.get_cookie('session').value)"
            qa=subprocess.check_output(['docker','exec','-i','supply-chain-superset','python','-'],input=auth.encode()).decode().split('QA=')[-1].strip()
            origin='http://127.0.0.1:8088'
            assert call("Network.setCookie",name='session',value=qa,url=origin,httpOnly=True)['success']
        else:
            origin="http://127.0.0.1:3011"
            call("Page.navigate",url=origin+"/login")
            time.sleep(3)
            assert evaluate("location.origin")==origin
            password=next(l.split("=",1)[1] for l in Path(".env").read_text().splitlines() if l.startswith("SC_GRAFANA_ADMIN_PASSWORD="))
            body=json.dumps(dict(user="admin",password=password))
            assert evaluate("fetch('/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify("+body+")}).then(r=>r.status)")==200
        for uid in [x for x in sys.argv[1:] if x.isalnum() or x.startswith('sc-')]:
            url=origin+('/superset/dashboard/'+uid+'/?standalone=1' if sup else '/d/'+uid+'/dash?kiosk')
            call("Page.navigate",url=url)
            time.sleep(5 if sup else 3.5)
            if uid=='5':
                colors=evaluate("[...document.querySelectorAll('path.region')].map(e=>e.style.fill)")
                print('Brazil: states',len(colors),'palette',list(set(colors))[:6])
                assert len(colors)==27 and 'none' not in colors
                evaluate("[...document.querySelectorAll('path.region')].find(e=>e.__data__.properties.ISO==='BR-SP').dispatchEvent(new MouseEvent('mouseenter',{bubbles:true}))")
                time.sleep(.7)
                tooltip=evaluate("document.querySelector('.superset-legacy-chart-country-map').textContent")
                print(tooltip)
                assert '41,746' in tooltip
                (dest/'br-SP.png').write_bytes(base64.b64decode(call('Page.captureScreenshot',format='png')['data']))
                evaluate("[...document.querySelectorAll('path.region')].find(e=>e.__data__.properties.ISO==='BR-SP').dispatchEvent(new MouseEvent('mouseout',{bubbles:true}))")
            if '--priority' in sys.argv:
                assert uid=='7'
                for event in ('mouseMoved','mousePressed','mouseReleased'):
                    call("Input.dispatchMouseEvent",type=event,x=670,y=674,button='left',clickCount=1)
                time.sleep(4)
                print(evaluate("document.body.innerText.slice(0,680)"))
                (dest/"priority.png").write_bytes(base64.b64decode(call("Page.captureScreenshot",format="png")["data"]))
                assert evaluate("document.body.innerText.slice(0,680).split('15').length>=4")
                continue
            if '--filters' in sys.argv:
                def click(expr):
                    xy=evaluate("(()=>{const e="+expr+";if(!e)return null;let r=e.getBoundingClientRect();return [r.x+r.width/2,r.y+r.height/2]})()")
                    assert xy,expr
                    for event in ['mousePressed','mouseReleased']:
                        call('Input.dispatchMouseEvent',type=event,x=xy[0],y=xy[1],button='left',clickCount=1)
                    time.sleep(0.9)
                click("document.querySelector('.ant-select-selector')")
                call("Input.insertText",text="SP")
                time.sleep(1)
                click("[...document.querySelectorAll('.ant-select-item-option')].find(e=>e.textContent.trim()=='SP')")
                call("Input.dispatchKeyEvent",type="keyDown",key="Escape",windowsVirtualKeyCode=27)
                click("[...document.querySelectorAll('button')].find(e=>e.innerText.toUpperCase().includes('APPLY FILTERS'))")
                time.sleep(5)
                print(evaluate('document.body.innerText.slice(0,750)'))
                assert evaluate("document.body.innerText.includes('41,746')")
                (dest/"filtered-SP.png").write_bytes(base64.b64decode(call("Page.captureScreenshot",format="png")["data"]))
                continue
            scroll="""(()=>{let a=[document.scrollingElement,...document.querySelectorAll('div')].filter(e=>e.clientHeight>450&&e.scrollHeight>e.clientHeight+20);return a.sort((x,y)=>y.scrollHeight-x.scrollHeight)[0]||document.scrollingElement})()"""
            height=evaluate(scroll+'.scrollHeight')
            print(uid,height,evaluate("document.body.innerText.slice(0,130)"),flush=True)
            notes=[]
            for step in range(0,min(height,8500),740):
                evaluate(scroll+'.scrollTop='+str(step))
                time.sleep(1.8)
                notes.append(evaluate('document.body.innerText'))
                (dest/f"{uid}-{step}.png").write_bytes(base64.b64decode(call("Page.captureScreenshot",format="png")["data"]))
            Path("logs/"+uid+".txt").write_text("\n".join(notes),encoding="utf8")
            print('errors', [l for l in set(notes[-1].splitlines()) if any(k in l.lower() for k in ['error','unexpected','failed','no data','invalid','exception','unable','oops'])][:8],flush=True)
        ws.close()
    finally:
        process.terminate()
        process.wait(timeout=20)
