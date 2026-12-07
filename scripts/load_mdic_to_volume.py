#!/usr/bin/env python3
"""Extrator externo MDIC (Comex Stat) -> Unity Catalog Volume.

Por que rodar fora do Databricks Serverless?
O Databricks Free Edition (e ambientes corporativos com Serverless Egress Control)
bloqueia DNS/egresso de internet aberta a partir dos notebooks Serverless.
Este script segue o padrão de arquitetura desacoplada:
  1. Baixa os CSVs oficiais do MDIC via HTTPS streaming (com validação e escrita atômica).
  2. Envia os arquivos para o Unity Catalog Volume usando a Databricks Files API (CLI OAuth).
  3. O Lakeflow Job (bronze_ingestion_job) lê exclusivamente do Volume via Auto Loader e COPY INTO.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import certifi
import requests

IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
PROFILE_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
MIN_YEAR = 2023
MAX_YEAR = 2026
MAX_YEARS_PER_RUN = 2
MAX_FILE_BYTES = 500 * 1024 * 1024  # 500 MB por arquivo
CHUNK_SIZE = 1024 * 1024  # 1 MB

MDIC_FACT_BASE_URL = "https://balanca.mdic.gov.br/balanca/bd/comexstat-bd/ncm"
MDIC_DIM_BASE_URL = "https://balanca.mdic.gov.br/balanca/bd/tabelas"
DIMENSION_FILES = (
    "ISIC_CUCI.csv",
    "NBM.csv",
    "NBM_NCM.csv",
    "NCM.csv",
    "NCM_CGCE.csv",
    "NCM_CUCI.csv",
    "NCM_FAT_AGREG.csv",
    "NCM_ISIC.csv",
    "NCM_PPE.csv",
    "NCM_PPI.csv",
    "NCM_SH.csv",
    "NCM_UNIDADE.csv",
    "PAIS.csv",
    "PAIS_BLOCO.csv",
    "UF.csv",
    "UF_MUN.csv",
    "URF.csv",
    "VIA.csv",
)


def validate_identifier(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(f"Identificador inválido para '{field_name}': {value!r}")
    return cleaned


def validate_profile(value: str) -> str:
    cleaned = value.strip()
    if not PROFILE_PATTERN.match(cleaned):
        raise ValueError(f"Nome de perfil Databricks inválido: {value!r}")
    return cleaned


def parse_years(raw_years: str) -> list[int]:
    years: list[int] = []
    for token in raw_years.split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        if not cleaned.isdigit():
            raise ValueError(f"Ano inválido: '{cleaned}'.")
        year = int(cleaned)
        if not (MIN_YEAR <= year <= MAX_YEAR):
            raise ValueError(f"Ano fora da faixa permitida ({MIN_YEAR}-{MAX_YEAR}): {year}")
        if year not in years:
            years.append(year)
    if not years:
        raise ValueError("Informe ao menos um ano válido.")
    if len(years) > MAX_YEARS_PER_RUN:
        raise ValueError(
            f"Limite de {MAX_YEARS_PER_RUN} anos por execução para controlar uso de espaço "
            f"no Databricks Free Edition (recebido: {years})."
        )
    return sorted(years)


def safe_local_path(base_dir: Path, subfolder: str, filename: str) -> Path:
    safe_name = os.path.basename(filename)
    if safe_name != filename or ".." in safe_name:
        raise ValueError(f"Nome de arquivo inválido: {filename}")
    resolved_base = base_dir.resolve()
    resolved_target = (resolved_base / subfolder / safe_name).resolve()
    if not str(resolved_target).startswith(str(resolved_base) + os.sep):
        raise ValueError(f"Caminho fora do diretório de staging: {resolved_target}")
    return resolved_target


def list_remote_files(databricks_bin: str, profile: str, remote_dir: str) -> set[str]:
    """Lista arquivos já existentes em uma subpasta do Unity Catalog Volume."""
    cmd = [databricks_bin, "fs", "ls", f"dbfs:{remote_dir}", "--profile", profile]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        return set()
    existing: set[str] = set()
    for line in proc.stdout.splitlines():
        parts = line.strip().split()
        if parts:
            existing.add(parts[-1].rstrip("/"))
    return existing


def build_ca_bundle(extra_ca_path: Path) -> str:
    """Combina o bundle oficial certifi com a CA intermediária AC SERPRO (GlobalSign R46).

    O servidor balanca.mdic.gov.br (SERPRO) possui certificado GlobalSign válido,
    porém omite a CA intermediária no handshake TLS. Combiná-la ao certifi mantém
    a verificação criptográfica TLS 100% ativa (sem jamais usar verify=False).
    """
    if not extra_ca_path.exists():
        return certifi.where()

    tmp_bundle = tempfile.NamedTemporaryFile(
        mode="w", suffix=".crt", prefix="comex_ca_bundle_", delete=False, encoding="utf-8"
    )
    with open(certifi.where(), "r", encoding="utf-8") as base_fh:
        tmp_bundle.write(base_fh.read())
    tmp_bundle.write("\n")
    with open(extra_ca_path, "r", encoding="utf-8") as extra_fh:
        tmp_bundle.write(extra_fh.read())
    tmp_bundle.close()
    return tmp_bundle.name


def download_file_atomic(
    session: requests.Session,
    url: str,
    destination: Path,
    ca_bundle: str,
    overwrite: bool = False,
) -> Path:
    """Baixa arquivo via HTTPS streaming (TLS verificado) com escrita atômica."""
    if destination.exists() and destination.stat().st_size > 0 and not overwrite:
        size_mb = destination.stat().st_size / (1024 * 1024)
        print(f"  [CACHE LOCAL] {destination.name} ({size_mb:.2f} MB)")
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.with_suffix(destination.suffix + ".tmp")
    print(f"  [DOWNLOAD] {url}")

    total_bytes = 0
    try:
        with session.get(url, stream=True, timeout=(20, 300), verify=ca_bundle) as resp:
            resp.raise_for_status()
            with open(tmp_path, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                    if not chunk:
                        continue
                    total_bytes += len(chunk)
                    if total_bytes > MAX_FILE_BYTES:
                        raise ValueError(f"Arquivo excedeu limite de {MAX_FILE_BYTES} bytes.")
                    fh.write(chunk)
        if total_bytes == 0:
            raise ValueError(f"Arquivo baixado está vazio: {url}")
        os.replace(tmp_path, destination)
        print(f"  [BAIXADO] {destination.name} ({total_bytes / (1024 * 1024):.2f} MB)")
        return destination
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def upload_to_volume(
    databricks_bin: str,
    profile: str,
    local_file: Path,
    remote_file: str,
    overwrite: bool = False,
) -> None:
    """Envia arquivo local para o Unity Catalog Volume via Databricks CLI."""
    cmd = [
        databricks_bin,
        "fs",
        "cp",
        str(local_file),
        f"dbfs:{remote_file}",
        "--profile",
        profile,
    ]
    if overwrite:
        cmd.append("--overwrite")
    print(f"  [UPLOAD] {local_file.name} -> {remote_file}")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Falha ao enviar {local_file.name} para {remote_file}: {proc.stderr.strip()}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Baixa CSVs oficiais do MDIC e envia ao Unity Catalog Volume no Databricks."
    )
    parser.add_argument("--years", default="2024", help="Anos separados por vírgula (máx. 2). Ex: 2024 ou 2024,2025")
    parser.add_argument("--catalog", default="workspace", help="Catálogo no Unity Catalog")
    parser.add_argument("--schema-prefix", default="comex_dev", help="Prefixo dos schemas")
    parser.add_argument("--volume", default="mdic_landing", help="Nome do Managed Volume")
    parser.add_argument("--profile", default="comex-free", help="Perfil no ~/.databrickscfg")
    parser.add_argument("--staging-dir", default="data/mdic", help="Diretório local temporário (ignorado no Git)")
    parser.add_argument("--overwrite", action="store_true", help="Força re-download e sobrescrita no Volume")
    args = parser.parse_args()

    catalog = validate_identifier(args.catalog, "catalog")
    schema_prefix = validate_identifier(args.schema_prefix, "schema_prefix")
    volume = validate_identifier(args.volume, "volume")
    profile = validate_profile(args.profile)
    years = parse_years(args.years)

    databricks_bin = shutil.which("databricks")
    if not databricks_bin:
        raise FileNotFoundError("Binário 'databricks' CLI não encontrado no PATH.")

    staging_dir = Path(args.staging_dir).resolve()
    base_volume = f"/Volumes/{catalog}/{schema_prefix}_raw/{volume}"

    print(f"=== MDIC -> Unity Catalog Volume ===")
    print(f"Anos alvo : {years}")
    print(f"Volume    : {base_volume}")
    print(f"Perfil    : {profile}\n")

    remote_cache = {
        folder: list_remote_files(databricks_bin, profile, f"{base_volume}/{folder}")
        for folder in ("exportacoes", "importacoes", "dimensoes")
    }

    items: list[tuple[str, str, str]] = []
    for year in years:
        items.append((f"{MDIC_FACT_BASE_URL}/EXP_{year}.csv", "exportacoes", f"EXP_{year}.csv"))
        items.append((f"{MDIC_FACT_BASE_URL}/IMP_{year}.csv", "importacoes", f"IMP_{year}.csv"))
    for dim_file in DIMENSION_FILES:
        items.append((f"{MDIC_DIM_BASE_URL}/{dim_file}", "dimensoes", dim_file))

    uploaded = 0
    skipped = 0

    extra_ca_path = Path(__file__).resolve().parent / "certs" / "acserproar46ovtlsca2025.crt"
    ca_bundle = build_ca_bundle(extra_ca_path)

    try:
        with requests.Session() as session:
            session.headers.update({"User-Agent": "comex-lakehouse-databricks/1.0"})
            for url, subfolder, filename in items:
                if not args.overwrite and filename in remote_cache[subfolder]:
                    print(f"[SKIP VOLUME] {subfolder}/{filename} já existe no Volume.")
                    skipped += 1
                    continue

                local_path = safe_local_path(staging_dir, subfolder, filename)
                download_file_atomic(
                    session, url, local_path, ca_bundle=ca_bundle, overwrite=args.overwrite
                )
                upload_to_volume(
                    databricks_bin,
                    profile,
                    local_path,
                    f"{base_volume}/{subfolder}/{filename}",
                    overwrite=args.overwrite,
                )
                uploaded += 1
    finally:
        if ca_bundle != certifi.where() and os.path.exists(ca_bundle):
            os.unlink(ca_bundle)

    print(f"\n[CONCLUÍDO] Enviados ao Volume: {uploaded} | Já existentes (skip): {skipped}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
