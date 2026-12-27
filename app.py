import asyncio
import ipaddress
import json
import re
import socket
import zipfile
from io import BytesIO
from pathlib import PurePosixPath
from urllib.parse import (
    urljoin, urlparse, urlunparse, unquote, parse_qsl, urlencode
)

import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from PIL import Image

app = FastAPI(title="RIPPER UNIVERSAL API", version="0.2.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

MAX_PAGE_BYTES = 8 * 1024 * 1024
MAX_IMAGE_BYTES = 25 * 1024 * 1024
TIMEOUT = httpx.Timeout(18.0, connect=8.0)
HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; RipperUniversal/1.0)",
    "Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8",
}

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
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
        raise HTTPException(400, "Destino no permitido.")
    try:
        infos = socket.getaddrinfo(
            host, p.port or (443 if p.scheme == "https" else 80),
            type=socket.SOCK_STREAM
        )
        if not infos:
            raise HTTPException(400, "No se pudo resolver el dominio.")
        for info in infos:
            ip = ipaddress.ip_address(info[4][0])
            if not ip.is_global:
                raise HTTPException(400, "La dirección apunta a una red privada o reservada.")
    except socket.gaierror:
        raise HTTPException(400, "No se pudo resolver el dominio.")
    return url


async def safe_get(client, url, limit=MAX_PAGE_BYTES):
    current = validate_public_url(url)
    for _ in range(5):
        async with client.stream("GET", current, follow_redirects=False) as r:
            if r.status_code in (301, 302, 303, 307, 308):
                loc = r.headers.get("location")
                if not loc:
                    break
                current = validate_public_url(urljoin(current, loc))
                continue
            r.raise_for_status()
            length = r.headers.get("content-length")
            if length and length.isdigit() and int(length) > limit:
                raise HTTPException(413, "El recurso supera el límite permitido.")
            chunks = []
            total = 0
            async for chunk in r.aiter_bytes():
                total += len(chunk)
                if total > limit:
                    raise HTTPException(413, "El recurso supera el límite permitido.")
                chunks.append(chunk)
            return r, b"".join(chunks), current
    raise HTTPException(400, "Demasiadas redirecciones.")


def parse_srcset(value):
    out = []
    for part in (value or "").split(","):
        bits = part.strip().split()
        if bits:
            out.append((bits[0], bits[1] if len(bits) > 1 else ""))
    return out


def extract_urls(html, base):
    soup = BeautifulSoup(html, "html.parser")
    found = {}

    def add(raw, source, original=False):
        if not raw:
            return
        raw = str(raw).strip().strip("'\"")
        if raw.startswith(("data:", "blob:", "javascript:")):
            return
        u = urljoin(base, raw)
        if urlparse(u).scheme not in ("http", "https"):
            return
        old = found.get(u)
        entry = {"url": u, "source": source, "original": bool(original)}
        if not old or (original and not old["original"]):
            found[u] = entry

    for tag in soup.find_all(["img", "source"]):
        for attr in (
            "src", "data-src", "data-original", "data-lazy-src",
            "data-zoom-image", "data-full", "data-large", "data-image",
            "data-hi-res-src", "data-large-image", "data-orig-file",
            "data-full-src", "data-original-src", "data-image-url",
            "data-url", "data-src-original"
        ):
            add(tag.get(attr), "html", attr in (
                "data-original", "data-zoom-image", "data-full", "data-large",
                "data-hi-res-src", "data-large-image", "data-orig-file",
                "data-full-src", "data-original-src", "data-src-original"
            ))
        for attr in ("srcset", "data-srcset", "data-lazy-srcset"):
            for u, _ in parse_srcset(tag.get(attr)):
                add(u, "srcset")
        parent = tag.parent
        for _ in range(3):
            if not parent:
                break
            if parent.name == "a" and parent.get("href"):
                add(parent.get("href"), "enlace-de-miniatura", True)
                break
            parent = parent.parent

    for tag in soup.find_all("a", href=True):
        href = tag["href"]
        if re.search(r"\.(jpe?g|png|webp|avif|gif|bmp|tiff?)(?:$|[?#])", href, re.I):
            add(href, "enlace", True)

    for tag in soup.find_all("meta"):
        key = (tag.get("property") or tag.get("name") or "").lower()
        if key in (
            "og:image", "og:image:url", "twitter:image",
            "twitter:image:src", "og:image:secure_url"
        ):
            add(tag.get("content"), "metadatos", True)

    for node in soup.find_all(style=True):
        for m in re.findall(r"url\(['\"]?(.*?)['\"]?\)", node.get("style", ""), re.I):
            add(m, "css")
    for style in soup.find_all("style"):
        for m in re.findall(r"url\(['\"]?(.*?)['\"]?\)", style.get_text(), re.I):
            add(m, "css")

    def walk(obj):
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k.lower() in (
                    "image", "images", "thumbnailurl", "contenturl",
                    "primaryimageofpage"
                ) and isinstance(v, (str, list, dict)):
                    for x in (v if isinstance(v, list) else [v]):
                        if isinstance(x, str):
                            add(x, "json-ld", k.lower() != "thumbnailurl")
                        elif isinstance(x, dict):
                            for key in ("url", "contentUrl", "thumbnailUrl"):
                                if x.get(key):
                                    add(x[key], "json-ld", key != "thumbnailUrl")
                walk(v)
        elif isinstance(obj, list):
            for x in obj:
                walk(x)

    for script in soup.find_all("script", type="application/ld+json"):
        try:
            walk(json.loads(script.string or script.get_text()))
        except Exception:
            pass

    return list(found.values())


def guess_larger_variants(item):
    """Generate likely original/full-size URLs; each is verified by downloading it."""
    url = item["url"]
    p = urlparse(url)
    path = p.path
    candidates = []

    def push(new_path=None, new_query=None, label="variante"):
        np = new_path if new_path is not None else path
        nq = new_query if new_query is not None else p.query
        u = urlunparse((p.scheme, p.netloc, np, p.params, nq, p.fragment))
        if u != url and all(x[0] != u for x in candidates):
            candidates.append((u, label))

    # Wikimedia Commons: /thumb/a/ab/File.jpg/320px-File.jpg -> /a/ab/File.jpg
    wm = re.match(r"^(.*?)/thumb(/.*?)/[^/]+$", path, re.I)
    if wm:
        push(new_path=wm.group(1) + wm.group(2), label="wikimedia-original")
    # WordPress generated image sizes.
    push(
        re.sub(r"-\d{2,5}x\d{2,5}(?=\.(?:jpe?g|png|webp|gif|avif)$)", "",
               path, flags=re.I),
        label="wordpress-original"
    )
    # Shopify image size suffixes.
    push(
        re.sub(r"_(?:thumb|small|compact|medium|large|grande|master|"
               r"\d{2,4}x\d{0,4})(?=\.(?:jpe?g|png|webp|gif|avif)$)",
               "", path, flags=re.I),
        label="shopify-original"
    )
    # Retina and common filename conventions.
    push(re.sub(r"@(?:2|3)x(?=\.)", "", path, flags=re.I), label="retina-original")
    push(re.sub(r"([_-])(?:thumb|thumbnail|small|mini|preview)[_-]", r"\1",
                path, flags=re.I), label="filename-original")

    # Cloudinary: remove transformation segments after /upload/.
    if "/upload/" in path:
        before, after = path.split("/upload/", 1)
        parts = after.split("/")
        while parts and re.search(
            r"^(w_|h_|c_|q_|f_|dpr_|ar_|fit_|crop_|e_|g_|bo_|b_|"
            r"fl_|t_)", parts[0], re.I
        ):
            parts.pop(0)
        push(new_path=before + "/upload/" + "/".join(parts),
             label="cloudinary-original")

    # Query-based CDNs (imgix, WordPress, custom image proxies).
    pairs = parse_qsl(p.query, keep_blank_values=True)
    resize = {
        "w", "width", "h", "height", "q", "quality", "fit", "crop",
        "dpr", "auto", "fm", "format", "resize", "sharpen", "rect",
        "ixlib", "s", " ver"
    }
    kept = [(k, v) for k, v in pairs if k.lower() not in resize]
    if len(kept) != len(pairs):
        push(new_query=urlencode(kept), label="query-original")

    # Common query parameters that explicitly request a thumbnail.
    for key in ("width", "w", "size", "resize"):
        if any(k.lower() == key for k, _ in pairs):
            larger = [(k, "original" if k.lower() == "size" else "0" if k.lower() == "resize" else "4000")
                      for k, v in pairs if k.lower() == key]
            rest = [(k, v) for k, v in pairs if k.lower() != key]
            push(new_query=urlencode(rest + larger), label="query-large")

    return candidates


def family_key(item):
    """Normalize known resize/tracking parameters to group likely same image."""
    p = urlparse(item["url"])
    path = p.path

    wm = re.match(r"^(.*?)/thumb(/.*?)/[^/]+$", path, re.I)
    if wm:
        path = wm.group(1) + wm.group(2)

    path = re.sub(r"-\d{2,5}x\d{2,5}(?=\.)", "", path, flags=re.I)
    path = re.sub(
        r"_(?:thumb|small|compact|medium|large|grande|master)(?=\.)",
        "", path, flags=re.I
    )
    path = re.sub(r"@(?:2|3)x(?=\.)", "", path, flags=re.I)

    ignored = {
        "w", "width", "h", "height", "q", "quality", "fit", "crop",
        "dpr", "auto", "fm", "format", "resize", "sharpen", "rect",
        "utm_source", "utm_medium", "utm_campaign", "utm_term",
        "utm_content", "fbclid", "gclid"
    }
    query = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
             if k.lower() not in ignored]
    return (p.netloc.lower(), path, urlencode(sorted(query)))


async def inspect_image(client, item, req):
    try:
        r, data, final = await safe_get(client, item["url"], MAX_IMAGE_BYTES)
        im = Image.open(BytesIO(data))
        im.verify()
        im = Image.open(BytesIO(data))
        w, h = im.size
        fmt = (im.format or "").lower()
        fmt = {"jpeg": "jpg"}.get(fmt, fmt)

        if not req.include_small and (w < req.min_width or h < req.min_height):
            return None
        if req.max_width and w > req.max_width:
            return None
        if req.max_height and h > req.max_height:
            return None
        if req.max_mb and len(data) > req.max_mb * 1024 * 1024:
            return None
        if req.format != "all" and fmt != req.format:
            return None

        name = PurePosixPath(unquote(urlparse(final).path)).name or f"image.{fmt}"
        return {
            **item,
            "url": final,
            "filename": name[:120],
            "width": w,
            "height": h,
            "size_bytes": len(data),
            "format": fmt,
            "preview_url": final,
        }
    except Exception:
        return None


@app.get("/")
def root():
    return {"service": "RIPPER UNIVERSAL", "status": "online", "version": "0.2.0"}


@app.post("/api/analyze")
async def analyze(req: AnalyzeRequest):
    if req.mode == "browser":
        raise HTTPException(
            501,
            "El modo navegador avanzado requiere Playwright; usa Automático en esta versión."
        )
    validate_public_url(req.url)

    async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS) as client:
        try:
            r, raw, final = await safe_get(client, req.url)
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(502, f"No se pudo abrir la página: {str(e)[:180]}")

        ctype = r.headers.get("content-type", "")
        if "html" not in ctype and not raw.lstrip().startswith((b"<!", b"<html", b"<HTML")):
            raise HTTPException(415, "La URL no parece ser una página HTML.")

        candidates = extract_urls(
            raw.decode(r.encoding or "utf-8", errors="replace"), final
        )

        expanded = []
        seen_urls = set()
        for item in candidates[:300]:
            if item["url"] not in seen_urls:
                expanded.append(item)
                seen_urls.add(item["url"])
            for variant_url, label in guess_larger_variants(item):
                if variant_url not in seen_urls:
                    expanded.append({
                        "url": variant_url,
                        "source": label,
                        "original": True
                    })
                    seen_urls.add(variant_url)

        sem = asyncio.Semaphore(10)

        async def bounded(item):
            async with sem:
                return await inspect_image(client, item, req)

        checked = await asyncio.gather(*(bounded(x) for x in expanded[:700]))
        valid = [x for x in checked if x]

        groups = {}
        for item in valid:
            groups.setdefault(family_key(item), []).append(item)

        images = []
        for variants in groups.values():
            variants.sort(
                key=lambda x: (x["width"] * x["height"], x["size_bytes"]),
                reverse=True
            )
            best = dict(variants[0])
            best["alternatives"] = [
                {
                    "url": v["url"],
                    "width": v["width"],
                    "height": v["height"],
                    "size_bytes": v["size_bytes"],
                    "format": v["format"],
                    "source": v["source"],
                }
                for v in variants[1:10]
            ]
            best["variants_found"] = len(variants)
            best["original"] = best.get("source") in {
                "enlace", "enlace-de-miniatura", "metadatos", "json-ld",
                "wikimedia-original", "wordpress-original", "shopify-original",
                "cloudinary-original", "query-original", "query-large",
                "filename-original", "retina-original"
            }
            images.append(best)

        images.sort(
            key=lambda x: (x["width"] * x["height"], x["size_bytes"]),
            reverse=True
        )

        return {
            "page": final,
            "images": images,
            "summary": {
                "references_found": len(candidates),
                "urls_checked": min(len(expanded), 700),
                "unique_image_groups": len(images),
                "groups_with_alternatives": sum(
                    1 for x in images if x["variants_found"] > 1
                ),
            },
            "warnings": [
                "Las variantes candidatas se descargan y verifican antes de aceptarse.",
                "La versión elegida es la de mayor resolución comprobada dentro de cada grupo.",
                "La etiqueta 'original' indica una ruta o fuente candidata; no garantiza que sea el archivo maestro del sitio.",
                "No se ejecuta JavaScript ni se superan inicios de sesión, firmas temporales o protecciones anti-bot."
            ],
        }


@app.post("/api/download.zip")
async def download_zip(req: ZipRequest):
    if not req.images or len(req.images) > 300:
        raise HTTPException(400, "Selecciona entre 1 y 300 imágenes.")

    buf = BytesIO()
    used = set()

    async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS) as client:
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for i, item in enumerate(req.images):
                try:
                    _, data, final = await safe_get(
                        client, item.url, MAX_IMAGE_BYTES
                    )
                    name = (
                        PurePosixPath(unquote(urlparse(final).path)).name
                        or item.filename
                        or f"imagen-{i+1}.jpg"
                    )
                    name = re.sub(r"[^A-Za-z0-9._-]+", "_", name)[:100]
                    root_name = name
                    n = 2
                    while name.lower() in used:
                        stem = PurePosixPath(root_name).stem
                        suffix = PurePosixPath(root_name).suffix
                        name = f"{stem}_{n}{suffix}"
                        n += 1
                    used.add(name.lower())
                    z.writestr(name, data)
                except Exception:
                    continue

    buf.seek(0)
    if not used:
        raise HTTPException(502, "No se pudo descargar ninguna imagen seleccionada.")

    return StreamingResponse(
        buf,
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=ripper-universal.zip"},
    )
