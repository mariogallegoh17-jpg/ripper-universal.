import asyncio
import hashlib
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
from PIL import Image, ImageOps

APP_VERSION = "0.4.0"
MAX_PAGE_BYTES = 10 * 1024 * 1024
MAX_IMAGE_BYTES = 30 * 1024 * 1024
MAX_PAGE_CANDIDATES = 500
MAX_CHECK_CANDIDATES = 900
CONCURRENCY = 12
TIMEOUT = httpx.Timeout(22.0, connect=10.0)

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,"
              "image/webp,image/apng,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,es;q=0.8",
}

app = FastAPI(title="RIPPER UNIVERSAL API", version=APP_VERSION)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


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


async def safe_get(client, url, limit=MAX_PAGE_BYTES, referer=None):
    current = validate_public_url(url)
    headers = {"Referer": referer} if referer else None
    for _ in range(6):
        async with client.stream(
            "GET", current, follow_redirects=False, headers=headers
        ) as response:
            if response.status_code in (301, 302, 303, 307, 308):
                location = response.headers.get("location")
                if not location:
                    break
                current = validate_public_url(urljoin(current, location))
                continue
            response.raise_for_status()
            content_length = response.headers.get("content-length")
            if content_length and content_length.isdigit() and int(content_length) > limit:
                raise HTTPException(413, "El recurso supera el límite permitido.")
            chunks, total = [], 0
            async for chunk in response.aiter_bytes():
                total += len(chunk)
                if total > limit:
                    raise HTTPException(413, "El recurso supera el límite permitido.")
                chunks.append(chunk)
            return response.status_code, dict(response.headers), b"".join(chunks), current
    raise HTTPException(400, "Demasiadas redirecciones.")


def add_candidate(found, raw, base, source, original=False, score=0):
    if not raw:
        return
    raw = str(raw).strip().strip("'\"")
    if not raw or raw.startswith(("data:", "blob:", "javascript:", "mailto:")):
        return
    raw = raw.replace("\\/", "/").replace("&amp;", "&")
    url = urljoin(base, raw)
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return
    if parsed.hostname.lower() in ("localhost",):
        return
    entry = {
        "url": url,
        "source": source,
        "original": bool(original),
        "source_score": int(score + (30 if original else 0)),
    }
    old = found.get(url)
    if old is None or entry["source_score"] > old["source_score"]:
        found[url] = entry


def parse_srcset(value):
    # Handles normal srcset entries and most data-free lazy srcsets.
    output = []
    for part in (value or "").split(","):
        bits = part.strip().split()
        if bits:
            output.append((bits[0], bits[1] if len(bits) > 1 else ""))
    return output


def extract_urls(html, base):
    soup = BeautifulSoup(html, "html.parser")
    found = {}

    # Image elements, responsive sources, lazy-load and common CMS attributes.
    attrs = (
        "src", "data-src", "data-original", "data-lazy-src", "data-zoom-image",
        "data-full", "data-large", "data-image", "data-hi-res-src",
        "data-large-image", "data-orig-file", "data-full-src",
        "data-original-src", "data-image-url", "data-url", "data-src-original",
        "data-fallback-src", "data-actualsrc", "data-cfsrc", "data pin-media"
    )
    for tag in soup.find_all(["img", "source", "video"]):
        for attr in attrs:
            value = tag.get(attr)
            high = attr in {
                "data-original", "data-zoom-image", "data-full", "data-large",
                "data-hi-res-src", "data-large-image", "data-orig-file",
                "data-full-src", "data-original-src", "data-src-original",
                "data-fallback-src", "data-actualsrc"
            }
            add_candidate(found, value, base, "html-" + attr, high, 15 if high else 0)
        for attr in ("srcset", "data-srcset", "data-lazy-srcset", "imagesrcset"):
            for value, descriptor in parse_srcset(tag.get(attr)):
                score = 10
                if descriptor.endswith("w"):
                    try:
                        score += min(int(descriptor[:-1]) // 100, 30)
                    except ValueError:
                        pass
                add_candidate(found, value, base, "srcset", False, score)

        parent = tag.parent
        for _ in range(4):
            if not parent:
                break
            if parent.name == "a" and parent.get("href"):
                add_candidate(found, parent.get("href"), base,
                              "enlace-de-miniatura", True, 25)
                break
            parent = parent.parent

    # Direct image links and links with image-like query paths.
    for tag in soup.find_all("a", href=True):
        href = tag["href"]
        if re.search(r"\.(jpe?g|png|webp|avif|gif|bmp|tiff?)(?:$|[?#])", href, re.I):
            add_candidate(found, href, base, "enlace-directo", True, 25)

    # Social metadata and common image metadata.
    for tag in soup.find_all("meta"):
        key = (tag.get("property") or tag.get("name") or tag.get("itemprop") or "").lower()
        if key in {
            "og:image", "og:image:url", "og:image:secure_url", "twitter:image",
            "twitter:image:src", "image", "thumbnail"
        }:
            add_candidate(found, tag.get("content"), base, "metadatos", True, 30)

    # CSS backgrounds and inline styles.
    css_pattern = re.compile(r"url\(\s*['\"]?(.*?)['\"]?\s*\)", re.I)
    for node in soup.find_all(style=True):
        for match in css_pattern.findall(node.get("style", "")):
            add_candidate(found, match, base, "css-inline")
    for style in soup.find_all("style"):
        for match in css_pattern.findall(style.get_text(" ", strip=True)):
            add_candidate(found, match, base, "css")

    # JSON-LD, including nested objects and arrays.
    def walk_json(obj):
        if isinstance(obj, dict):
            for key, value in obj.items():
                low = key.lower()
                if low in {
                    "image", "images", "thumbnailurl", "contenturl",
                    "primaryimageofpage", "associatedmedia"
                }:
                    values = value if isinstance(value, list) else [value]
                    for entry in values:
                        if isinstance(entry, str):
                            add_candidate(found, entry, base, "json-ld",
                                          low != "thumbnailurl", 25)
                        elif isinstance(entry, dict):
                            for subkey in ("url", "contentUrl", "thumbnailUrl"):
                                if entry.get(subkey):
                                    add_candidate(
                                        found, entry[subkey], base, "json-ld",
                                        subkey.lower() != "thumbnailurl", 25
                                    )
                walk_json(value)
        elif isinstance(obj, list):
            for entry in obj:
                walk_json(entry)

    for script in soup.find_all("script", type="application/ld+json"):
        try:
            walk_json(json.loads(script.string or script.get_text()))
        except Exception:
            pass

    # Embedded page state often contains image URLs not present in visible HTML.
    for script in soup.find_all("script"):
        text = script.string or script.get_text()
        if not text or len(text) > 2_000_000:
            continue
        for match in re.findall(
            r"""https?:\\?/\\?/[^"'\\\s<>]+?\.(?:jpe?g|png|webp|avif|gif)(?:\?[^"'\\\s<>]*)?""",
            text, re.I
        ):
            add_candidate(found, match, base, "javascript-embedded")
        for match in re.findall(
            r"""["'](?:image|imageUrl|image_url|original|originalUrl|contentUrl)["']\s*:\s*["']([^"']+)["']""",
            text, re.I
        ):
            add_candidate(found, match, base, "javascript-json", True, 20)

    return list(found.values())


def guess_larger_variants(item):
    """
    Generate conservative, verifiable larger-image candidates from common
    public CDN/CMS URL conventions. Every candidate is fetched and decoded
    before it can appear in results; guesses are never treated as proof.
    """
    url = item["url"]
    p = urlparse(url)
    path = p.path
    pairs = parse_qsl(p.query, keep_blank_values=True)
    candidates = []
    seen = {url}

    def push(new_path=None, new_query=None, label="variante", score=10):
        np = new_path if new_path is not None else path
        nq = new_query if new_query is not None else p.query
        candidate = urlunparse((p.scheme, p.netloc, np, p.params, nq, ""))
        if candidate != url and candidate not in seen:
            candidates.append((candidate, label, score))
            seen.add(candidate)

    image_ext = r"(?:jpe?g|png|webp|gif|avif|bmp|tiff?)"

    # Wikimedia thumbnail path: /thumb/.../320px-File.jpg -> /.../File.jpg
    wm = re.match(r"^(.*?)/thumb(/.*?)/[^/]+$", path, re.I)
    if wm:
        push(new_path=wm.group(1) + wm.group(2),
             label="wikimedia-original", score=42)

    # WordPress: generated -WIDTHxHEIGHT, -scaled and -rotated variants.
    push(re.sub(r"-\d{2,5}x\d{2,5}(?=\." + image_ext + r"$)", "",
                path, flags=re.I),
         label="wordpress-original", score=38)
    push(re.sub(r"-(?:scaled|rotated)(?=\." + image_ext + r"$)", "",
                path, flags=re.I),
         label="wordpress-unscaled", score=25)

    # Shopify image size suffixes.
    push(re.sub(
        r"_(?:thumb|small|compact|medium|large|grande|master|"
        r"\d{2,4}x\d{0,4})(?=\." + image_ext + r"$)",
        "", path, flags=re.I
    ), label="shopify-original", score=38)

    # Retina and common thumbnail filename suffixes.
    push(re.sub(r"@(?:2|3)x(?=\." + image_ext + r"$)", "",
                path, flags=re.I),
         label="retina-original", score=26)
    push(re.sub(
        r"([_-])(?:thumb|thumbnail|small|mini|preview|medium)(?=\." + image_ext + r"$)",
        "", path, flags=re.I
    ), label="filename-original", score=24)

    # Cloudinary: remove transformation components after /upload/.
    if "/upload/" in path:
        before, after = path.split("/upload/", 1)
        parts = after.split("/")
        while parts and re.search(
            r"^(?:w_|h_|c_|q_|f_|dpr_|ar_|fit_|crop_|e_|g_|bo_|b_|fl_|"
            r"t_|d_|r_|a_|so_|eo_|du_|vc_|ac_|br_|fps_)",
            parts[0], re.I
        ):
            parts.pop(0)
        if parts:
            push(new_path=before + "/upload/" + "/".join(parts),
                 label="cloudinary-original", score=36)

    # Wix-style media transforms: remove a path segment made of resize/crop options.
    wix_path = re.sub(
        r"/(?:v1/)?(?:fill|fit|crop|scale|thumbnail)/[^/]+(?=/)",
        "", path, flags=re.I
    )
    if wix_path != path:
        push(new_path=wix_path, label="wix-untransformed", score=30)

    # ImageKit transformation path: /tr:w-300,h-200/... -> original asset path.
    imagekit_path = re.sub(r"/tr:[^/]+(?=/)", "", path, flags=re.I)
    if imagekit_path != path:
        push(new_path=imagekit_path, label="imagekit-original", score=34)

    # Remove common resize/quality/format parameters, retaining identity parameters.
    resize_keys = {
        "w", "width", "h", "height", "q", "quality", "fit", "crop", "dpr",
        "auto", "fm", "format", "resize", "sharpen", "rect", "ixlib",
        "size", "imwidth", "maxwidth", "max_width", "max_height"
    }
    kept = [(k, v) for k, v in pairs if k.lower() not in resize_keys]
    if len(kept) != len(pairs):
        push(new_query=urlencode(kept), label="query-original", score=34)

    # Try explicit larger widths only when the URL already exposes a width parameter.
    for key, old_value in pairs:
        low = key.lower()
        if low not in {"w", "width", "imwidth", "maxwidth"}:
            continue
        try:
            old_width = int(re.sub(r"\D", "", old_value))
        except (TypeError, ValueError):
            old_width = 0
        if not old_width:
            continue
        rest = [(k, v) for k, v in pairs if k.lower() != low]
        for width in (1200, 1600, 2000, 2400, 3000):
            if width > old_width:
                push(new_query=urlencode(rest + [(key, str(width))]),
                     label="query-larger", score=18)

    # Common path transforms, including resize/thumbnail directory names.
    push(re.sub(
        r"/(?:resize|resized|thumbnail|thumb|small|medium|large)/",
        "/", path, flags=re.I
    ), label="path-original", score=20)

    # Generic dimensions embedded in the filename, e.g. photo-640x480.jpg.
    push(re.sub(r"([_-])\d{2,5}x\d{2,5}(?=\." + image_ext + r"$)",
                "", path, flags=re.I),
         label="filename-dimensions-removed", score=24)

    return candidates

def dhash(image):
    """Small perceptual fingerprint; helps group resized/re-encoded copies."""
    try:
        image = ImageOps.exif_transpose(image).convert("L").resize((9, 8))
        pixels = list(image.getdata())
        bits = 0
        for row in range(8):
            for col in range(8):
                left = pixels[row * 9 + col]
                right = pixels[row * 9 + col + 1]
                bits = (bits << 1) | int(left > right)
        return f"{bits:016x}"
    except Exception:
        return None


def hamming_hex(a, b):
    try:
        return (int(a, 16) ^ int(b, 16)).bit_count()
    except Exception:
        return 64


def canonical_family(item):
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
        "w", "width", "h", "height", "q", "quality", "fit", "crop", "dpr",
        "auto", "fm", "format", "resize", "sharpen", "rect", "utm_source",
        "utm_medium", "utm_campaign", "utm_term", "utm_content", "fbclid", "gclid"
    }
    query = sorted(
        (k.lower(), v) for k, v in parse_qsl(p.query, keep_blank_values=True)
        if k.lower() not in ignored
    )
    return p.netloc.lower(), path, urlencode(query)


async def inspect_image(client, item, req, page_url):
    try:
        _, headers, data, final = await safe_get(
            client, item["url"], MAX_IMAGE_BYTES, referer=page_url
        )
        with Image.open(BytesIO(data)) as im:
            im.verify()
        with Image.open(BytesIO(data)) as im:
            # Keep the decoder's format before EXIF transpose, which may
            # create a new image object without the original format metadata.
            fmt = (im.format or "").lower()
            im = ImageOps.exif_transpose(im)
            width, height = im.size
            if not fmt:
                content_type = headers.get("content-type", "").split(";", 1)[0].lower()
                fmt = {
                    "image/jpeg": "jpeg", "image/jpg": "jpeg",
                    "image/png": "png", "image/webp": "webp",
                    "image/gif": "gif", "image/avif": "avif",
                    "image/bmp": "bmp", "image/tiff": "tiff",
                    "image/svg+xml": "svg",
                }.get(content_type, "")
            if not fmt:
                suffix = PurePosixPath(urlparse(final).path).suffix.lower().lstrip(".")
                fmt = {"jpg": "jpeg", "jpe": "jpeg"}.get(suffix, suffix)
            fmt = {"jpeg": "jpg"}.get(fmt, fmt)
            fingerprint = dhash(im)

        if not req.include_small and (
            width < req.min_width or height < req.min_height
        ):
            return None
        if req.max_width and width > req.max_width:
            return None
        if req.max_height and height > req.max_height:
            return None
        if req.max_mb and len(data) > req.max_mb * 1024 * 1024:
            return None
        if req.format != "all" and fmt != req.format.lower():
            return None

        name = PurePosixPath(unquote(urlparse(final).path)).name or f"image.{fmt}"
        return {
            **item,
            "url": final,
            "filename": name[:140],
            "width": width,
            "height": height,
            "size_bytes": len(data),
            "format": fmt,
            "preview_url": final,
            "content_type": headers.get("content-type", ""),
            "fingerprint": fingerprint,
            "pixels": width * height,
        }
    except Exception:
        return None


def group_images(valid):
    # First group by URL patterns, then merge likely identical images by dHash.
    url_groups = {}
    for item in valid:
        url_groups.setdefault(canonical_family(item), []).append(item)

    representatives = []
    for variants in url_groups.values():
        variants.sort(
            key=lambda x: (x["pixels"], x["size_bytes"], x["source_score"]),
            reverse=True
        )
        representatives.append(variants)

    merged = []
    for variants in representatives:
        best_hash = variants[0].get("fingerprint")
        match = None
        if best_hash:
            for group in merged:
                other_hash = group[0][0].get("fingerprint")
                if other_hash and hamming_hex(best_hash, other_hash) <= 5:
                    match = group
                    break
        if match is None:
            merged.append([variants])
        else:
            match.append(variants)

    output = []
    for families in merged:
        flattened = [item for family in families for item in family]
        # Remove exact URL duplicates.
        unique = {}
        for item in flattened:
            previous = unique.get(item["url"])
            if previous is None or item["source_score"] > previous["source_score"]:
                unique[item["url"]] = item
        variants = list(unique.values())
        variants.sort(
            key=lambda x: (x["pixels"], x["size_bytes"], x["source_score"]),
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
            for v in variants[1:16]
        ]
        best["variants_found"] = len(variants)
        best["original"] = bool(
            best.get("original") or best.get("source_score", 0) >= 45
        )
        alternative_pixels = [v["width"] * v["height"] for v in variants[1:]]
        if not alternative_pixels:
            best["quality_note"] = (
                "No se encontraron otras variantes para comparar; esta es la única versión verificada."
            )
        elif any(pixels == best["pixels"] for pixels in alternative_pixels):
            best["quality_note"] = (
                "Hay alternativas con la misma resolución; se comparan también formato y tamaño de archivo."
            )
        else:
            best["quality_note"] = (
                "Mayor resolución verificada entre las variantes encontradas; no garantiza que sea el archivo maestro."
            )
        # Internal fields are not needed by the frontend.
        for key in ("fingerprint", "pixels", "source_score", "content_type"):
            best.pop(key, None)
        output.append(best)

    output.sort(
        key=lambda x: (x["width"] * x["height"], x["size_bytes"]),
        reverse=True
    )
    return output


@app.get("/")
def root():
    return {
        "service": "RIPPER UNIVERSAL",
        "status": "online",
        "version": APP_VERSION,
        "features": [
             "responsive-images", "lazy-load", "metadata", "json-ld",
            "embedded-image-urls", "cms-cdn-variants", "expanded-variant-heuristics",
            "image-verification", "duplicate-grouping", "zip-download"
        ],
    }


@app.get("/health")
def health():
    return {"status": "ok", "version": APP_VERSION}


@app.post("/api/analyze")
async def analyze(req: AnalyzeRequest):
    if req.mode == "browser":
        raise HTTPException(
            501,
            "El modo navegador JavaScript requiere un navegador headless instalado. "
            "Usa Automático en esta versión."
        )
    if req.min_width < 0 or req.min_height < 0 or req.max_mb < 0:
        raise HTTPException(400, "Los límites no pueden ser negativos.")
    validate_public_url(req.url)

    async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS) as client:
        try:
            _, page_headers, raw, final = await safe_get(
                client, req.url, MAX_PAGE_BYTES
            )
        except HTTPException:
            raise
        except httpx.HTTPStatusError as e:
            status = e.response.status_code
            raise HTTPException(
                502,
                f"El sitio de destino rechazó la solicitud o respondió HTTP {status}. "
                "Puede bloquear servidores automatizados."
            )
        except Exception as e:
            raise HTTPException(502, f"No se pudo abrir la página: {str(e)[:160]}")

        content_type = page_headers.get("content-type", "")
        if "html" not in content_type and not raw.lstrip().startswith(
            (b"<!", b"<html", b"<HTML", b"<!--")
        ):
            raise HTTPException(415, "La URL no parece ser una página HTML.")

        # Content-Type may be just "text/html" with no charset parameter.
        # Never treat the MIME type itself as a text encoding.
        charset_match = re.search(
            r"charset\s*=\s*[\"']?([^;\s\"']+)",
            content_type,
            flags=re.IGNORECASE,
        )
        encoding = charset_match.group(1) if charset_match else "utf-8"
        try:
            html = raw.decode(encoding, errors="replace")
        except LookupError:
            # Some sites advertise an invalid/unknown charset; UTF-8 is the safe fallback.
            html = raw.decode("utf-8", errors="replace")
        candidates = extract_urls(html, final)

        expanded, seen = [], set()
        for item in candidates[:MAX_PAGE_CANDIDATES]:
            if item["url"] not in seen:
                expanded.append(item)
                seen.add(item["url"])
            for variant_url, label, score in guess_larger_variants(item):
                if variant_url not in seen:
                    expanded.append({
                        "url": variant_url,
                        "source": label,
                        "original": True,
                        "source_score": score + 30,
                    })
                    seen.add(variant_url)

        semaphore = asyncio.Semaphore(CONCURRENCY)

        async def bounded(item):
            async with semaphore:
                return await inspect_image(client, item, req, final)

        checked = await asyncio.gather(
            *(bounded(item) for item in expanded[:MAX_CHECK_CANDIDATES])
        )
        valid = [item for item in checked if item]
        images = group_images(valid)

        return {
            "page": final,
            "version": APP_VERSION,
            "images": images,
            "summary": {
                "references_found": len(candidates),
                "candidate_urls_generated": len(expanded),
                "urls_checked": min(len(expanded), MAX_CHECK_CANDIDATES),
                "valid_images": len(valid),
                "unique_image_groups": len(images),
                "groups_with_alternatives": sum(
                    1 for image in images if image["variants_found"] > 1
                ),
            },
            "warnings": [
                "Cada variante se descarga y se verifica como imagen real antes de incluirse.",
                "Las imágenes se agrupan por patrones de URL y similitud visual aproximada.",
                "La seleccionada es la de mayor resolución comprobada entre las versiones accesibles.",
                "La etiqueta original es una estimación basada en la fuente y la ruta; no certifica el archivo maestro.",
                "Las variantes se generan mediante patrones conocidos de URL y se verifican descargando la imagen; no se garantiza encontrar el archivo maestro." ,
                "Esta versión no ejecuta JavaScript, no inicia sesión y no evita bloqueos, firmas temporales ni protecciones anti-bot."
            ],
        }


@app.post("/api/download.zip")
async def download_zip(req: ZipRequest):
    if not req.images or len(req.images) > 300:
        raise HTTPException(400, "Selecciona entre 1 y 300 imágenes.")

    buffer = BytesIO()
    used = set()
    async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS) as client:
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for index, item in enumerate(req.images):
                try:
                    _, _, data, final = await safe_get(
                        client, item.url, MAX_IMAGE_BYTES
                    )
                    name = (
                        PurePosixPath(unquote(urlparse(final).path)).name
                        or item.filename or f"imagen-{index + 1}.jpg"
                    )
                    name = re.sub(r"[^A-Za-z0-9._-]+", "_", name)[:110]
                    root_name = name
                    number = 2
                    while name.lower() in used:
                        stem = PurePosixPath(root_name).stem
                        suffix = PurePosixPath(root_name).suffix
                        name = f"{stem}_{number}{suffix}"
                        number += 1
                    used.add(name.lower())
                    archive.writestr(name, data)
                except Exception:
                    continue

    buffer.seek(0)
    if not used:
        raise HTTPException(502, "No se pudo descargar ninguna imagen seleccionada.")

    return StreamingResponse(
        buffer,
        media_type="application/zip",
        headers={
            "Content-Disposition":
                "attachment; filename=ripper-universal-images.zip"
        },
    )
