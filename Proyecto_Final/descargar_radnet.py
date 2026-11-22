#!/usr/bin/env python3
"""Descarga los datos gamma de RadNet (EPA) para todas las estaciones.

Lee https://www.epa.gov/radnet/radnet-csv-file-downloads y, por estación, baja:
  - el ZIP histórico (años anteriores al año en curso)
  - los años que el ZIP no cubre (hasta el año en curso), vía la API de RadNet

Genera: datos/radnet/estaciones.csv con estado, ciudad, fecha de inicio
de cada flujo (gamma / tasa de exposición) y los enlaces de descarga.
"""
import argparse
import csv
import html
import http.client
import re
import sys
import time
from datetime import date
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

PAGE_URL = "https://www.epa.gov/radnet/radnet-csv-file-downloads"
UA = "Mozilla/5.0 (compatible; radnet-download-script)"

STATE_RE = re.compile(r'<h2><a class="ck-anchor" id="([A-Z]{2})"></a>([^<]+)</h2>')
# Cada estación empieza con un enlace a su página: <a href="/radnet/radnet-near-real-time-air-data-...">Ciudad, ST</a>
STATION_RE = re.compile(r'<a href="(/radnet/radnet-[^"]+)"[^>]*>([^<]+)</a>')
LINK_RE = re.compile(r'<a[^>]*href="([^"]+)"[^>]*>(.*?)</a>', re.S)
GAMMA_RE = re.compile(r"([A-Z][a-z]+ \d{1,2}, \d{4})\s*\(gamma gross count")
EXPO_RE = re.compile(r"([A-Z][a-z]+ \d{1,2}, \d{4})\s*\(exposure rate\)")


def codificar_url(url):
    """Codifica espacios y otros caracteres en la ruta (p. ej. '.../NM/NAVAJO LAKE').

    Conserva '/' y los '%XX' ya presentes, así que no codifica dos veces.
    """
    partes = urllib.parse.urlsplit(url.strip())
    ruta = urllib.parse.quote(partes.path, safe="/%")
    return urllib.parse.urlunsplit((partes.scheme, partes.netloc, ruta, partes.query, partes.fragment))


def fetch(url, retries=4, timeout=60):
    """GET con reintentos; devuelve bytes."""
    url = codificar_url(url)
    for intento in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError) as e:
            if intento == retries:
                raise
            espera = 2 ** intento
            print(f"    reintento {intento}/{retries - 1} en {espera}s ({e})", file=sys.stderr)
            time.sleep(espera)


def parse_estaciones(page_html):
    """Devuelve una lista de dicts, una por estación."""
    estados = [(m.start(), m.group(1)) for m in STATE_RE.finditer(page_html)]
    inicios = list(STATION_RE.finditer(page_html))
    estaciones = []
    for i, m in enumerate(inicios):
        fin = inicios[i + 1].start() if i + 1 < len(inicios) else len(page_html)
        bloque = page_html[m.start():fin]
        # el último estado cuyo encabezado precede a la estación
        estado = next((e for pos, e in reversed(estados) if pos < m.start()), "")
        links = [u for u, _ in LINK_RE.findall(bloque)]
        zip_url = next((u for u in links if u.lower().endswith(".zip")), "")
        ytd_url = next((u for u in links if "/api/rest/csv/" in u), "")
        if not (zip_url or ytd_url):
            continue  # enlace de /radnet/ que no es una estación
        gamma = GAMMA_RE.search(bloque)
        expo = EXPO_RE.search(bloque)
        estaciones.append({
            "estado": estado,
            "ciudad": html.unescape(m.group(2)).split(",")[0].strip(),
            "gamma_inicio": gamma.group(1) if gamma else "",
            "exposicion_inicio": expo.group(1) if expo else "",
            "pagina": "https://www.epa.gov" + m.group(1),
            "zip_url": zip_url,
            "ytd_url": ytd_url,
        })
    return estaciones


def slug(e):
    return f"{e['estado']}_{re.sub(r'[^a-z0-9]+', '_', e['ciudad'].lower()).strip('_')}"


def guardar_tabla(estaciones, path):
    campos = ["estado", "ciudad", "gamma_inicio", "exposicion_inicio", "pagina", "zip_url", "ytd_url"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos)
        w.writeheader()
        w.writerows(estaciones)


def anios_faltantes(e, hasta):
    """Años que el ZIP no cubre (desde fin_zip+1 hasta `hasta`) y la URL de la API para cada uno.

    La página a veces trae el año equivocado en el enlace 'year to date' (p. ej. 2025 o '20256'),
    así que se reconstruye la URL a partir de la plantilla /csv/<año>/fixed/<ST>/<CIUDAD>.
    """
    m = re.search(r"_(\d{4})-(\d{4})(?:_\d+)?\.zip$", e["zip_url"], re.I)
    fin_zip = int(m.group(1)) if m else hasta - 1
    plantilla = re.sub(r"/csv/\d+/", "/csv/{anio}/", e["ytd_url"])
    if "{anio}" not in plantilla:
        return []
    return [(a, plantilla.format(anio=a)) for a in range(fin_zip + 1, hasta + 1)]


def descargar(url, destino):
    """Baja a un .part y renombra al terminar, para que un corte no deje archivos a medias."""
    tmp = destino.with_suffix(destino.suffix + ".part")
    datos = fetch(url)
    tmp.write_bytes(datos)
    tmp.replace(destino)
    return len(datos)


def extraer_zip(zip_path, carpeta):
    """Extrae solo archivos regulares dentro de `carpeta` (protege contra rutas '../')."""
    carpeta.mkdir(parents=True, exist_ok=True)
    base = carpeta.resolve()
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if info.is_dir():
                continue
            destino = (carpeta / Path(info.filename).name).resolve()  # aplanar
            if base not in destino.parents:
                print(f"    omitido (ruta sospechosa): {info.filename}", file=sys.stderr)
                continue
            with z.open(info) as src, open(destino, "wb") as dst:
                dst.write(src.read())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--salida", default="datos/radnet", help="carpeta de salida (default: datos/radnet)")
    ap.add_argument("--estados", nargs="*", help="códigos de estado a descargar, p.ej. CA TX")
    ap.add_argument("--dry-run", action="store_true", help="solo genera estaciones.csv, no descarga")
    ap.add_argument("--sin-ytd", action="store_true", help="omite los CSV de la API (años no cubiertos por el ZIP)")
    ap.add_argument("--sin-extraer", action="store_true", help="no descomprime los ZIP")
    ap.add_argument("--pausa", type=float, default=1.0, help="segundos entre descargas (default: 1)")
    args = ap.parse_args()

    salida = Path(args.salida)
    zips_dir, csv_dir, ytd_dir = salida / "zips", salida / "csv", salida / "ytd"
    for d in (salida, zips_dir, ytd_dir):
        d.mkdir(parents=True, exist_ok=True)

    print(f"Leyendo {PAGE_URL} ...")
    estaciones = parse_estaciones(fetch(PAGE_URL).decode("utf-8", errors="replace"))
    if not estaciones:
        sys.exit("No se encontraron estaciones: la página cambió de estructura.")
    guardar_tabla(estaciones, salida / "estaciones.csv")
    sin_zip = [slug(e) for e in estaciones if not e["zip_url"]]
    print(f"{len(estaciones)} estaciones -> {salida / 'estaciones.csv'}")
    if sin_zip:
        print(f"  sin ZIP histórico: {', '.join(sin_zip)}")

    if args.dry_run:
        return

    if args.estados:
        pedidos = {s.upper() for s in args.estados}
        estaciones = [e for e in estaciones if e["estado"] in pedidos]
        print(f"Filtrado a {len(estaciones)} estaciones de {sorted(pedidos)}")

    errores = []
    for i, e in enumerate(estaciones, 1):
        nombre = slug(e)
        print(f"[{i}/{len(estaciones)}] {nombre}")
        tareas = []
        if e["zip_url"]:
            tareas.append(("zip", e["zip_url"], zips_dir / Path(e["zip_url"]).name))
        if e["ytd_url"] and not args.sin_ytd:
            for anio, url in anios_faltantes(e, date.today().year):
                # el año en curso cambia a diario: se vuelve a bajar siempre
                tareas.append((f"api {anio}", url, ytd_dir / f"{nombre}_{anio}.csv"))
        for tipo, url, destino in tareas:
            try:
                actual = tipo == f"api {date.today().year}"
                if destino.exists() and destino.stat().st_size > 0 and not actual:
                    print(f"    {tipo}: ya existe, se omite")
                else:
                    n = descargar(url, destino)
                    print(f"    {tipo}: {n / 1e6:.1f} MB")
                    time.sleep(args.pausa)
                if tipo == "zip" and not args.sin_extraer:
                    extraer_zip(destino, csv_dir / nombre)
            except (urllib.error.URLError, http.client.HTTPException, ValueError, TimeoutError,
                    ConnectionError, zipfile.BadZipFile, OSError) as err:
                print(f"    {tipo}: ERROR {err}", file=sys.stderr)
                errores.append((nombre, tipo, str(err)))
                if tipo == "zip" and destino.exists() and not zipfile.is_zipfile(destino):
                    destino.unlink()  # evita dejar un ZIP corrupto que se "omitiría" después

    print(f"\nListo. Errores: {len(errores)}")
    for nombre, tipo, err in errores:
        print(f"  {nombre} [{tipo}]: {err}")
    if errores:
        print("Vuelve a ejecutar el script: solo reintentará lo que falta.")
        sys.exit(1)


if __name__ == "__main__":
    main()
