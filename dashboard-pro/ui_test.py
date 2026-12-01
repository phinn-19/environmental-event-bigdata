from pathlib import Path
import sys,re,io,json
from urllib.parse import urlsplit,parse_qs
from playwright.sync_api import sync_playwright
from PIL import Image,ImageDraw
from server import init
from operations import attach
root=Path(__file__).parent
a=init(sys.argv[1],sys.argv[2]);c=attach(a)
from sources import SourceViews
a.sources=SourceViews(a,sys.argv[3],sys.argv[4])
# Real bulk records, mock operational response only for UI interaction tests.
real=a.day({'day':'2025-03-27','page':'1'}); e=real['events'][0]; snapshot=c.snapshot('recent_2026');snapshot.update(state='VALID_NONEMPTY',events=[e],sha='test-only');job={'state':'IDLE','owned':False};calls=[]
def bridge(path,opts=None):
    u=urlsplit(path);q={k:v[-1] for k,v in parse_qs(u.query).items()}
    try:
        if u.path=='/api/op/snapshot': r=dict(snapshot,key=q['namespace'],mode=q.get('mode','active'))
        elif u.path=='/api/op/job':r=job.copy()
        elif u.path=='/api/session':r={'token':'test'}
        elif u.path=='/api/op/action':
            req=json.loads(opts['body']);calls.append(req['action']);job.update(state='RUNNING' if req['action']!='stop' else 'STOP_REQUESTED',owned=True,action='start' if req['action']=='stop' else req['action']);r=job.copy()
        elif u.path=='/api/llm/preview':r={'prompt':'TEST_ONLY','gemini_ready':True,'groq_ready':True,'gemini_model':'mock','groq_model':'mock'}
        elif u.path=='/api/llm/explain':
            req=json.loads(opts['body']);assert req['consent'] is True;calls.append('llm');r={'provider':'Mock','model':'mock','used_fallback':False,'text':'# TEST_ONLY\n\n**Nội dung**\n- Một mục\n- <img src=x onerror=alert(1)>\n\n1. Mục số'}
        else:r={'/api/overview':a.overview,'/api/day':a.day,'/api/event':a.detail,'/api/sources/inventory':a.sources.inventory,'/api/sources/aq':a.sources.aq_public,'/api/sources/aq-points':a.sources.aq_points,'/api/sources/weather-points':a.sources.weather_points,'/api/sources/weather':a.sources.weather}[u.path](q)
        return {'ok':True,'payload':r}
    except Exception as exc:return {'ok':False,'payload':{'error':type(exc).__name__}}
# Mocked map tiles deliberately not actual geography; tests prove visibility and fallback only.
im=Image.new('RGB',(256,256),'#e8e8e0');d=ImageDraw.Draw(im);d.line((0,80,256,200),fill='#a6c0bf',width=5);b=io.BytesIO();im.save(b,format='PNG');tile=b.getvalue()
with sync_playwright() as p:
    browser=p.chromium.launch(executable_path='/usr/bin/chromium',args=['--no-sandbox']);page=browser.new_page(viewport={'width':1440,'height':1000},device_scale_factor=1);errors=[];page.on('pageerror',lambda e:errors.append(str(e)));page.on('dialog',lambda d:d.accept())
    failed=[False]
    page.route('https://tile.openstreetmap.org/**',lambda route:route.abort() if failed[0] else route.fulfill(status=200,content_type='image/png',body=tile));page.expose_function('testAPI',bridge)
    html=(root/'static/index.html').read_text();html=re.sub(r'<link[^>]+>','',html);html=re.sub(r'<script[^>]*>.*?</script>','',html);page.set_content(html);page.add_style_tag(content=(root/'static/style.css').read_text());page.evaluate('window.fetch=async(path,opts)=>{const r=await window.testAPI(path,opts);return {ok:r.ok,json:async()=>r.payload}}');page.add_script_tag(content=(root/'static/app.js').read_text())
    page.wait_for_function("document.querySelector('#notice').textContent.startsWith('Archive đã xác minh')",timeout=60000);page.wait_for_selector('#overviewmap.raster-ready',timeout=15000);assert page.locator('#overviewmap .smooth-points .event-marker').count()==100
    # Independently compare actual marker screen center with the corresponding XYZ tile pixel.
    def align(id,event):
        page.wait_for_selector(f'#{id}.raster-ready',timeout=15000)
        return page.evaluate("""([id,e])=>{const h=document.getElementById(id),p=h.querySelector('.event-marker'),z=Number(h.querySelector('.smooth-tile-level:last-child').dataset.level),S=256*2**z;const x=(e.centroid_longitude+180)/360*S,y=(.5-Math.log(Math.tan(Math.PI/4+e.centroid_latitude*Math.PI/360))/(2*Math.PI))*S;const tile=h.querySelector(`img[src$='/${z}/${Math.floor(x/256)}/${Math.floor(y/256)}.png']`);if(!tile)return {error:'Expected geographic tile not loaded'};const r=tile.getBoundingClientRect(),m=p.getBoundingClientRect();return {dx:(m.left+m.width/2)-(r.left+x%256),dy:(m.top+m.height/2)-(r.top+y%256)};}""",[id,event])
    # Verify standard Mercator separately from the map renderer.
    assert page.evaluate("Math.abs(merc(105.834,21.028)[1]-(.5-Math.log(Math.tan(Math.PI/4+21.028*Math.PI/360))/(2*Math.PI)))<1e-12")
    last=a.day({'day':'2025-12-31','page':'1'})['events'][0]
    err=align('overviewmap',last);assert abs(err.get('dx',999))<1 and abs(err.get('dy',999))<1,err
    page.wait_for_selector('#overviewmap .source-marker[data-source=era]',timeout=30000)
    page.locator('#overviewmap [data-layer=era]').uncheck();assert page.locator('#overviewmap .source-marker[data-source=era]:visible').count()==0
    page.locator('#overviewmap [data-layer=era]').check();assert page.locator('#overviewmap .source-marker[data-source=era]:visible').count()>0
    page.locator('#overviewmap').scroll_into_view_if_needed();box=page.locator('#overviewmap').bounding_box();x0=page.locator('#overviewmap .smooth-points circle').first.get_attribute('cx');page.mouse.move(box['x']+box['width']*.2,box['y']+box['height']*.6);page.mouse.down();page.mouse.move(box['x']+box['width']*.2+90,box['y']+box['height']*.6+25,steps=12);page.wait_for_timeout(200);assert page.locator('#overviewmap .smooth-points circle').first.get_attribute('cx')!=x0;assert page.locator('#overviewmap .smooth-points circle').count()==100;page.mouse.up();assert not page.locator('#detail').is_visible();page.wait_for_timeout(400)
    assert page.locator('#kpis strong').all_text_contents()[:3]==['48.374','410','0']
    page.locator('[data-view=explore]').click();page.select_option('#day','2025-03-27');page.wait_for_function("document.querySelector('#daycaption').textContent.includes('2025-03-27')");page.wait_for_selector('#exploremap.raster-ready');assert '837' in page.locator('#daycaption').inner_text();err=align('exploremap',e);assert abs(err.get('dx',999))<1 and abs(err.get('dy',999))<1,err;assert page.locator('#exploremap .smooth-points .event-marker').count()==100
    page.locator('#exploremap .smooth-points .event-marker').first.evaluate('e=>e.dispatchEvent(new MouseEvent("click",{bubbles:true}))');page.wait_for_selector('.llm-run');page.wait_for_function("document.querySelector('.llm-config').textContent.includes('Đã cấu hình')");assert page.locator('.llm-run').is_disabled();page.locator('.llm-consent').check();page.locator('.llm-run').click();page.wait_for_function("document.querySelector('.llm-result').textContent.includes('TEST_ONLY')");assert page.locator('.ai-copy h3').count()==2 and page.locator('.ai-copy strong').count()==1 and page.locator('.ai-copy li').count()==3 and page.locator('.ai-copy img').count()==0;page.locator('#close').click()
    failed[0]=True;page.locator('#exploremap [data-zoom=in]').click();page.wait_for_function("document.querySelector('#exploremap .basemap-status').textContent.includes('tile lỗi')");assert page.locator('#exploremap .regional-map').is_visible();assert page.locator('#exploremap .smooth-points .event-marker').count()==100
    page.locator('#next').click();page.wait_for_function("document.querySelector('#daycaption').textContent.includes('trang 2/9')");page.select_option('#day','2024-11-17');page.wait_for_selector('#exploremap .source-marker[data-source=aq]',timeout=60000);assert page.locator('#exploremap .source-marker[data-source=era]').count()>0;page.locator('#exploremap .source-marker[data-source=aq]').first.evaluate('e=>e.dispatchEvent(new MouseEvent("click",{bubbles:true}))');assert 'PM2.5 trung bình dòng thô' in page.locator('#exploremap .layer-info').inner_text();page.locator('[data-view=quality]').click();assert page.locator('#monthly tr').count()==14
    page.locator('.source-nav[data-go=air]').click();page.wait_for_function("document.querySelector('#aqstatus').textContent.startsWith('Đã xác minh bytes')",timeout=60000);assert page.locator('#aqkpis strong').all_text_contents()[:3]==['393.397','107.090','98.702'];assert page.locator('#aqseries svg').count()==1;page.screenshot(path='/tmp/n07-refine-aq.png',full_page=True);page.locator('.source-nav[data-go=weather]').click();page.select_option('#weathermonth','2025-12');page.wait_for_function("document.querySelector('#weatherstatus').textContent.includes('2025-12')",timeout=60000);assert page.locator('#weathertable tr').count()==31;assert page.locator('#tempchart svg').count()==1 and page.locator('#rainchart svg').count()==1;page.screenshot(path='/tmp/n07-refine-weather.png',full_page=True);page.locator('[data-view=operations]').click();page.wait_for_selector('#opevents button');page.locator('#opevents button').click();page.wait_for_selector('.llm-run');assert 'Evidence IDs' in page.locator('#detailbody').inner_text();page.locator('#close').click();page.locator('[data-sync=start]').click();page.wait_for_function("document.querySelector('#opjob').textContent.includes('RUNNING')");page.locator('[data-sync=stop]').click();page.wait_for_function("document.querySelector('#opjob').textContent.includes('STOP_REQUESTED')");assert calls==['llm','start','stop'],calls
    assert not errors,errors;print('BROWSER_PASS: real bulk + AQ/ERA5; drag moves before pointerup; retained markers on tile errors; safe AI Markdown; mock operational controls; no JS errors');browser.close()
