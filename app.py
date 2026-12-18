import asyncio, io, ipaddress, json, re, socket, zipfile
from urllib.parse import urljoin, urlparse, unquote
from pathlib import PurePosixPath
import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, HttpUrl
from PIL import Image
from io import BytesIO

app = FastAPI(title="RIPPER UNIVERSAL API")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
MAX_PAGE_BYTES = 8 * 1024 * 1024
MAX_IMAGE_BYTES = 25 * 1024 * 1024
TIMEOUT = httpx.Timeout(18.0, connect=8.0)
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; RipperUniversal/1.0; +https://example.invalid)"}

class AnalyzeRequest(BaseModel):
    url: str
    mode: str = "auto"
    scroll: bool = True
    include_small: bool = False
    min_width: int = 300
    min_height: int = 200
    max_width: int = 0
    max_height: int = 0
    max_mb: float = 0
    format: str = "all"

class DownloadItem(BaseModel):
    url: str
    filename: str = "image"

class ZipRequest(BaseModel):
    images: list[DownloadItem]

def validate_public_url(url: str):
    p = urlparse(url)
    if p.scheme not in ("http", "https") or not p.hostname or p.username or p.password:
        raise HTTPException(400, "Solo se permiten URLs HTTP/HTTPS públicas.")
    host = p.hostname.lower()
    if host in ("localhost",) or host.endswith((".localhost", ".local", ".internal")):
        raise HTTPException(400, "Destino no permitido.")
    try:
        infos = socket.getaddrinfo(host, p.port or (443 if p.scheme == "https" else 80), type=socket.SOCK_STREAM)
        for info in infos:
            ip = ipaddress.ip_address(info[4][0])
            if not ip.is_global:
                raise HTTPException(400, "La dirección apunta a una red privada o reservada.")
    except socket.gaierror:
        raise HTTPException(400, "No se pudo resolver el dominio.")
    return url

async def safe_get(client, url, limit=MAX_PAGE_BYTES):
    current = validate_public_url(url)
    for _ in range(4):
        r = await client.get(current, follow_redirects=False)
        if r.status_code in (301,302,303,307,308):
            loc = r.headers.get("location")
            if not loc: break
            current = validate_public_url(urljoin(current, loc))
            continue
        r.raise_for_status()
        data = await r.aread()
        if len(data) > limit:
            raise HTTPException(413, "El recurso supera el límite permitido.")
        return r, data, current
    raise HTTPException(400, "Demasiadas redirecciones.")


def parse_srcset(value):
    out=[]
    for part in (value or "").split(","):
        bits=part.strip().split()
        if bits: out.append((bits[0], bits[1] if len(bits)>1 else ""))
    return out

def extract_urls(html, base):
    soup=BeautifulSoup(html,"html.parser"); found={}
    def add(raw, source, original=False):
        if not raw: return
        raw=str(raw).strip().strip("'\"")
        if raw.startswith(("data:","blob:","javascript:")): return
        u=urljoin(base,raw)
        if urlparse(u).scheme not in ("http","https"): return
        old=found.get(u)
        if not old or original: found[u]={"url":u,"source":source,"original":bool(original)}
    for tag in soup.find_all(["img","source"]):
        for attr in ("src","data-src","data-original","data-lazy-src","data-zoom-image","data-full",
                     "data-large","data-image","data-hi-res-src","data-large-image","data-orig-file","data-full-src"):
            add(tag.get(attr),"html",attr in ("data-original","data-zoom-image","data-full","data-large",
                "data-hi-res-src","data-large-image","data-orig-file","data-full-src"))
        for attr in ("srcset","data-srcset","data-lazy-srcset"):
            for u,_ in parse_srcset(tag.get(attr)): add(u,"srcset")
        parent=tag.parent
        for _ in range(3):
            if not parent: break
            if parent.name=="a" and parent.get("href"):
                add(parent.get("href"),"enlace-de-miniatura",True); break
            parent=parent.parent
    for tag in soup.find_all("a",href=True):
        if re.search(r"\.(jpe?g|png|webp|avif|gif|bmp|tiff?)(?:$|[?#])",tag["href"],re.I):
            add(tag["href"],"enlace",True)
    for tag in soup.find_all("meta"):
        key=(tag.get("property") or tag.get("name") or "").lower()
        if key in ("og:image","og:image:url","twitter:image","twitter:image:src","og:image:secure_url"):
            add(tag.get("content"),"metadatos",True)
    for node in soup.find_all(style=True):
        for m in re.findall(r"url\((?:['\"]?)(.*?)(?:['\"]?)\)",node.get("style",""),re.I): add(m,"css")
    for style in soup.find_all("style"):
        for m in re.findall(r"url\((?:['\"]?)(.*?)(?:['\"]?)\)",style.get_text(),re.I): add(m,"css")
    def walk(obj):
        if isinstance(obj,dict):
            for k,v in obj.items():
                if k.lower() in ("image","images","thumbnailurl","contenturl","primaryimageofpage") and isinstance(v,(str,list,dict)):
                    for x in (v if isinstance(v,list) else [v]):
                        if isinstance(x,str): add(x,"json-ld",True)
                        elif isinstance(x,dict):
                            for key in ("url","contentUrl","thumbnailUrl"):
                                if x.get(key): add(x[key],"json-ld",key!="thumbnailUrl")
                walk(v)
        elif isinstance(obj,list):
            for x in obj: walk(x)
    for script in soup.find_all("script",type="application/ld+json"):
        try: walk(json.loads(script.string or script.get_text()))
        except Exception: pass
    return list(found.values())

def guess_larger_variants(item):
    from urllib.parse import urlunparse, parse_qsl, urlencode
    url=item["url"]; p=urlparse(url); path=p.path; candidates=[]
    def push(new_path=None,new_query=None,label="variante"):
        u=urlunparse((p.scheme,p.netloc,new_path if new_path is not None else path,p.params,
                      new_query if new_query is not None else p.query,p.fragment))
        if u!=url and all(x[0]!=u for x in candidates): candidates.append((u,label))
    push(re.sub(r"-\d{2,5}x\d{2,5}(?=\.(?:jpe?g|png|webp|gif|avif)$)","",path,flags=re.I),label="wordpress-original")
    push(re.sub(r"_(?:thumb|small|compact|medium|large|grande|1024x1024|2048x2048)(?=\.(?:jpe?g|png|webp|gif|avif)$)","",path,flags=re.I),label="shopify-original")
    push(re.sub(r"@2x(?=\.(?:jpe?g|png|webp|gif|avif)$)","",path,flags=re.I),label="retina-original")
    push(re.sub(r"(/)(?:thumb|thumbnail|small|mini)[_-]",r"\1",path,flags=re.I),label="filename-original")
    if re.search(r"/upload/(?:[^/]+/)+(?:[^/]+)$",path) and re.search(r"(?:w_|h_|c_|q_|f_|dpr_|ar_)",path):
        push(re.sub(r"(/upload/)(?:[^/]+/)+",r"\1",path,count=1),label="cloudinary-original")
    if p.query:
        pairs=parse_qsl(p.query,keep_blank_values=True)
        resize={"w","width","h","height","q","quality","fit","crop","dpr","auto","fm","format","resize","sharpen","rect"}
        kept=[(k,v) for k,v in pairs if k.lower() not in resize]
        if len(kept)!=len(pairs): push(new_query=urlencode(kept),label="query-original")
    return candidates

async def inspect_image(client, item, req):
    try:
        r,data,final=await safe_get(client,item["url"],MAX_IMAGE_BYTES)
        im=Image.open(BytesIO(data))
        w,h=im.size; fmt=(im.format or "").lower()
        fmt={"jpeg":"jpg"}.get(fmt,fmt)
        if not req.include_small and (w<req.min_width or h<req.min_height): return None
        if req.max_width and w>req.max_width: return None
        if req.max_height and h>req.max_height: return None
        if req.max_mb and len(data)>req.max_mb*1024*1024: return None
        if req.format!="all" and fmt!=req.format: return None
        name=PurePosixPath(unquote(urlparse(final).path)).name or f"image.{fmt}"
        return {**item,"url":final,"filename":name[:120],"width":w,"height":h,"size_bytes":len(data),"format":fmt,"preview_url":final}
    except Exception:
        return None

@app.get("/")
def root():
    return {"service":"RIPPER UNIVERSAL","status":"online"}


@app.post("/api/analyze")
async def analyze(req: AnalyzeRequest):
    if req.mode=="browser":
        raise HTTPException(501,"El modo navegador avanzado requiere Playwright; usa Automático en esta versión.")
    validate_public_url(req.url)
    async with httpx.AsyncClient(timeout=TIMEOUT,headers=HEADERS) as client:
        try: r,raw,final=await safe_get(client,req.url)
        except HTTPException: raise
        except Exception as e: raise HTTPException(502,f"No se pudo abrir la página: {str(e)[:180]}")
        ctype=r.headers.get("content-type","")
        if "html" not in ctype and not raw.lstrip().startswith((b"<!",b"<html",b"<HTML")):
            raise HTTPException(415,"La URL no parece ser una página HTML.")
        candidates=extract_urls(raw.decode(r.encoding or "utf-8",errors="replace"),final)
        expanded=[]; seen=set()
        for item in candidates[:250]:
            if item["url"] not in seen: expanded.append(item); seen.add(item["url"])
            for variant_url,label in guess_larger_variants(item):
                if variant_url not in seen:
                    expanded.append({"url":variant_url,"source":label,"original":True}); seen.add(variant_url)
        sem=asyncio.Semaphore(10)
        async def bounded(item):
            async with sem: return await inspect_image(client,item,req)
        checked=await asyncio.gather(*(bounded(x) for x in expanded[:500]))
        valid=[x for x in checked if x]
        def family_key(item):
            from urllib.parse import urlsplit,parse_qsl,urlencode
            u=urlsplit(item["url"])
            path=re.sub(r"-\d{2,5}x\d{2,5}(?=\.)","",u.path,flags=re.I)
            path=re.sub(r"_(?:thumb|small|compact|medium|large|grande)(?=\.)","",path,flags=re.I)
            path=re.sub(r"@2x(?=\.)","",path,flags=re.I)
            q=[(k,v) for k,v in parse_qsl(u.query,keep_blank_values=True)
               if k.lower() not in {"w","width","h","height","q","quality","fit","crop","dpr","auto","fm","format"}]
            return (u.netloc.lower(),path,urlencode(q))
        groups={}
        for item in valid: groups.setdefault(family_key(item),[]).append(item)
        images=[]
        for variants in groups.values():
            variants.sort(key=lambda x:(x["width"]*x["height"],x["size_bytes"]),reverse=True)
            best=variants[0]
            best["original"]=bool(best.get("original") or best.get("source") in
                ("enlace","enlace-de-miniatura","metadatos","json-ld","wordpress-original",
                 "shopify-original","cloudinary-original","query-original","filename-original"))
            best["alternatives"]=[{"url":v["url"],"width":v["width"],"height":v["height"],
                "size_bytes":v["size_bytes"],"format":v["format"],"source":v["source"]}
                for v in variants[1:8]]
            best["variants_found"]=len(variants)
            images.append(best)
        images.sort(key=lambda x:(x["width"]*x["height"],x["size_bytes"]),reverse=True)
        return {"page":final,"images":images,"warnings":[
            f"Se detectaron {len(candidates)} referencias y se comprobaron hasta {len(expanded[:500])} URLs, incluidas variantes probables de tamaño completo.",
            "Se agruparon variantes conocidas y se seleccionó la mayor resolución verificada.",
            "No se ejecuta JavaScript ni se superan inicios de sesión, bloqueos, firmas temporales o protecciones anti-bot."
        ]}

@app.post("/api/download.zip")
async def download_zip(req: ZipRequest):
    if not req.images or len(req.images)>300: raise HTTPException(400,"Selecciona entre 1 y 300 imágenes.")
    buf=BytesIO(); used=set()
    async with httpx.AsyncClient(timeout=TIMEOUT,headers=HEADERS) as client:
        with zipfile.ZipFile(buf,"w",zipfile.ZIP_DEFLATED) as z:
            for i,item in enumerate(req.images):
                try:
                    _,data,final=await safe_get(client,item.url,MAX_IMAGE_BYTES)
                    name=PurePosixPath(unquote(urlparse(final).path)).name or item.filename or f"imagen-{i+1}.jpg"
                    name=re.sub(r"[^A-Za-z0-9._-]+","_",name)[:100]
                    root=name; n=2
                    while name.lower() in used:
                        stem=PurePosixPath(root).stem; suffix=PurePosixPath(root).suffix
                        name=f"{stem}_{n}{suffix}"; n+=1
                    used.add(name.lower()); z.writestr(name,data)
                except Exception:
                    continue
    buf.seek(0)
    if not used: raise HTTPException(502,"No se pudo descargar ninguna imagen seleccionada.")
    return StreamingResponse(buf,media_type="application/zip",headers={"Content-Disposition":"attachment; filename=ripper-universal.zip"})
