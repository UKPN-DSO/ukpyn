"""Smart meter data integration via Azure Blob Storage (SAS token access).

Smart meter data is published as Parquet (or CSV) files in an Azure Blob Storage
container. Access is restricted: approved users are issued a read-only SAS
token by the UK Power Networks DSO team. The storage location is public
(:data:`DEFAULT_URL`); only the token is secret and no credentials are stored
in this package.

Requires: pip install ukpyn[smart-meter]

Setup:
    Set the SAS token you were issued as an environment variable (or in a
    ``.env`` file in your project root)::

        UKPN_SMART_METER_SAS_TOKEN="sv=...&sp=rl&se=...&sig=..."

    Optional overrides:
        ``UKPN_SMART_METER_URL`` – use a different container/folder URL.
        ``UKPN_SMART_METER_SAS_URL`` – full URL including the token (legacy).

Example:
    from ukpyn.integrations import smart_meter

    smart_meter.list_files(prefix="2024/")
    df = smart_meter.load("2024/01/readings.parquet")
    df = smart_meter.load_many(prefix="2024/", cache_dir="data/smart_meter")
    paths = smart_meter.download_all(prefix="2024/", dest_dir="data/smart_meter")
"""

from __future__ import annotations

import io
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

from ..exceptions import AuthenticationError, NotFoundError, UKPNError

if TYPE_CHECKING:
    import pandas as pd

DEFAULT_URL: str = (
    "https://ukpnoppublicdata001.blob.core.windows.net/dsodataset/"
    "smart_meter_voltage_competition"
)
SAS_TOKEN_ENV_VAR: str = "UKPN_SMART_METER_SAS_TOKEN"
URL_ENV_VAR: str = "UKPN_SMART_METER_URL"
SAS_URL_ENV_VAR: str = "UKPN_SMART_METER_SAS_URL"
INSTALL_HINT: str = "pip install ukpyn[smart-meter]"
ACCESS_HINT: str = (
    "Smart meter data access is restricted. "
    "Request a SAS token from dso.data@ukpowernetworks.co.uk."
)
PARQUET_SUFFIX: str = ".parquet"
CSV_SUFFIX: str = ".csv"
DATA_SUFFIXES: tuple[str, ...] = (PARQUET_SUFFIX, CSV_SUFFIX)
PREVIEW_BYTES: int = 1_000_000


def _check_deps() -> None:
    """Check that azure-storage-blob, pandas and pyarrow are installed."""
    missing = []
    for module in ("azure.storage.blob", "pandas", "pyarrow"):
        try:
            __import__(module)
        except ImportError:
            missing.append(module)
    if missing:
        raise ImportError(
            f"Smart meter integration requires {', '.join(missing)}.\n"
            f"Install with: {INSTALL_HINT}"
        )


def _container_client_from_url(sas_url: str) -> Any:
    from azure.storage.blob import ContainerClient

    return ContainerClient.from_container_url(sas_url)


def _resolve_sas_url(sas_token: str | None, sas_url: str | None) -> str:
    """Build the full SAS URL from arguments or environment variables.

    Precedence: ``sas_url`` argument, ``sas_token`` argument,
    ``UKPN_SMART_METER_SAS_TOKEN``, then legacy ``UKPN_SMART_METER_SAS_URL``.
    """
    if sas_url:
        return sas_url.strip()
    token = (sas_token or os.getenv(SAS_TOKEN_ENV_VAR) or "").strip()
    if token:
        if token.lower().startswith("https://"):
            return token
        base = (os.getenv(URL_ENV_VAR) or DEFAULT_URL).split("?")[0].rstrip("/")
        return f"{base}?{token.lstrip('?')}"
    legacy = os.getenv(SAS_URL_ENV_VAR)
    if legacy:
        return legacy.strip()
    raise AuthenticationError(
        f"{SAS_TOKEN_ENV_VAR} environment variable is not set. {ACCESS_HINT}\n"
        f"  export {SAS_TOKEN_ENV_VAR}='sv=...&sig=...'  # Linux / macOS\n"
        f"  $env:{SAS_TOKEN_ENV_VAR}='sv=...&sig=...'    # PowerShell\n"
        "Or add it to a .env file in your project root."
    )


def _split_sas_url(sas_url: str) -> tuple[str, str]:
    """Validate a SAS URL and split it into ``(container SAS URL, root folder)``.

    The URL may point at a folder inside the container, e.g.
    ``https://acct.blob.core.windows.net/container/folder?sig=...``; the
    folder becomes a prefix applied to every blob name. Errors never echo the
    URL because it contains the token.
    """
    parts = urlsplit(sas_url)
    if parts.scheme != "https" or not parts.netloc:
        raise AuthenticationError(
            "Smart meter storage URL must be an https:// Azure Blob URL."
        )
    segments = [s for s in parts.path.split("/") if s]
    if not segments:
        raise AuthenticationError(
            "Smart meter storage URL must include the container name, e.g. "
            "https://<account>.blob.core.windows.net/<container>"
        )
    if "sig" not in parse_qs(parts.query):
        raise AuthenticationError(
            "Smart meter SAS token is incomplete (missing 'sig'). Use the full "
            "token, e.g. 'sv=...&sp=rl&se=...&sig=...'."
        )
    container_url = f"https://{parts.netloc}/{segments[0]}?{parts.query}"
    root = "/".join(segments[1:])
    return container_url, f"{root}/" if root else ""


@contextmanager
def _translate_azure_errors(target: str) -> Iterator[None]:
    """Map Azure SDK errors to ukpyn exceptions.

    The original exception is suppressed (``from None``) so request URLs,
    which carry the SAS token, can never leak into tracebacks or logs.
    """
    from azure.core.exceptions import (
        ClientAuthenticationError,
        HttpResponseError,
        ResourceNotFoundError,
    )

    try:
        yield
    except ResourceNotFoundError:
        raise NotFoundError(f"Smart meter file not found: {target}") from None
    except ClientAuthenticationError as err:
        code = getattr(err, "error_code", None)
        raise AuthenticationError(
            "Smart meter SAS token was rejected (it may have expired or been "
            f"revoked; error code: {code}). {ACCESS_HINT}"
        ) from None
    except HttpResponseError as err:
        code = getattr(err, "error_code", None)
        if err.status_code in (401, 403):
            raise AuthenticationError(
                "Smart meter SAS token does not grant access to "
                f"{target} (error code: {code}). {ACCESS_HINT}"
            ) from None
        raise UKPNError(
            f"Azure Blob Storage request failed for {target} (error code: {code}).",
            status_code=err.status_code,
        ) from None


def _hive_partitions(blob_name: str) -> dict[str, str]:
    """Extract ``key=value`` partition segments from a blob path."""
    partitions = {}
    for segment in blob_name.split("/")[:-1]:
        key, sep, value = segment.partition("=")
        if sep and key:
            partitions[key] = value
    return partitions


def _add_partition_columns(df: pd.DataFrame, blob_name: str) -> pd.DataFrame:
    for key, value in _hive_partitions(blob_name).items():
        if key not in df.columns:
            df[key] = value
    return df


class SmartMeterClient:
    """Read-only client for the smart meter data container (Parquet or CSV).

    Blob names passed to and returned by this client are relative to the
    configured folder (by default ``smart_meter_voltage_competition/``).

    Args:
        sas_token: SAS token (``sv=...&sig=...``). Defaults to the
            ``UKPN_SMART_METER_SAS_TOKEN`` environment variable (``.env`` is
            loaded automatically). It is appended to :data:`DEFAULT_URL`, or
            to ``UKPN_SMART_METER_URL`` if set.
        sas_url: Full SAS URL including the token; overrides ``sas_token``.
        max_concurrency: Parallel connections used per blob download.
    """

    def __init__(
        self,
        sas_token: str | None = None,
        sas_url: str | None = None,
        max_concurrency: int = 4,
    ) -> None:
        _check_deps()
        from ..config import load_environment

        load_environment()
        container_url, self._root = _split_sas_url(_resolve_sas_url(sas_token, sas_url))
        self._container = _container_client_from_url(container_url)
        self._max_concurrency = max_concurrency

    def __repr__(self) -> str:
        account = getattr(self._container, "account_name", "?")
        container = getattr(self._container, "container_name", "?")
        return (
            f"SmartMeterClient(account={account!r}, container={container!r}, "
            f"folder={self._root!r})"
        )

    def _blob(self, name: str) -> str:
        return self._root + name.lstrip("/")

    def list_files(
        self, prefix: str = "", suffix: str | tuple[str, ...] = DATA_SUFFIXES
    ) -> list[str]:
        """List blob names under ``prefix`` ending with ``suffix``.

        By default only data files (``.parquet`` and ``.csv``) are listed.
        Pass ``suffix=""`` to list every blob.
        """
        return [name for name, _ in self._list_with_sizes(prefix, suffix)]

    def file_sizes(
        self, prefix: str = "", suffix: str | tuple[str, ...] = DATA_SUFFIXES
    ) -> dict[str, int]:
        """Return ``{file name: size in bytes}`` for files under ``prefix``."""
        return dict(self._list_with_sizes(prefix, suffix))

    def preview(
        self, blob_name: str, nrows: int = 10, **read_kwargs: Any
    ) -> pd.DataFrame:
        """Return the first ``nrows`` rows of a file without downloading all of it.

        For CSV files only the first ~1 MB is fetched. Parquet files are read
        in full, so prefer :meth:`load` with ``columns`` for large Parquet data.
        """
        import pandas as pd

        if not blob_name.lower().endswith(CSV_SUFFIX):
            return self.load(blob_name, **read_kwargs).head(nrows)
        with _translate_azure_errors(blob_name):
            raw = self._container.download_blob(
                self._blob(blob_name), offset=0, length=PREVIEW_BYTES
            ).readall()
        if len(raw) >= PREVIEW_BYTES:
            raw = raw[: raw.rfind(b"\n") + 1]
        df = pd.read_csv(io.BytesIO(raw), nrows=nrows, **read_kwargs)
        return _add_partition_columns(df, blob_name)

    def _list_with_sizes(
        self, prefix: str, suffix: str | tuple[str, ...]
    ) -> list[tuple[str, int]]:
        start = self._blob(prefix)
        suffixes = (suffix,) if isinstance(suffix, str) else suffix
        suffixes = tuple(s.lower() for s in suffixes)
        with _translate_azure_errors(prefix or "<root>"):
            return sorted(
                (blob.name[len(self._root) :], blob.size)
                for blob in self._container.list_blobs(name_starts_with=start or None)
                if blob.name.lower().endswith(suffixes)
            )

    def _read_bytes(self, blob_name: str) -> bytes:
        with _translate_azure_errors(blob_name):
            return self._container.download_blob(
                self._blob(blob_name), max_concurrency=self._max_concurrency
            ).readall()

    def download(
        self,
        blob_name: str,
        dest_dir: str | Path = "smart_meter_data",
        overwrite: bool = False,
        _expected_size: int | None = None,
    ) -> Path:
        """Download one blob to ``dest_dir``, preserving its folder structure.

        Existing files are reused unless ``overwrite`` is set or their size
        differs from the blob's.

        Returns:
            Local path of the downloaded file.
        """
        root = Path(dest_dir).resolve()
        target = (root / blob_name).resolve()
        if not target.is_relative_to(root):
            raise ValueError(f"Refusing to write outside {root}: {blob_name}")

        if target.exists() and not overwrite:
            if _expected_size is None:
                with _translate_azure_errors(blob_name):
                    _expected_size = (
                        self._container.get_blob_client(self._blob(blob_name))
                        .get_blob_properties()
                        .size
                    )
            if target.stat().st_size == _expected_size:
                return target

        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + ".part")
        partial.write_bytes(self._read_bytes(blob_name))
        partial.replace(target)
        return target

    def download_all(
        self,
        prefix: str = "",
        dest_dir: str | Path = "smart_meter_data",
        overwrite: bool = False,
    ) -> list[Path]:
        """Download every data file (Parquet or CSV) under ``prefix`` to ``dest_dir``."""
        return [
            self.download(name, dest_dir, overwrite=overwrite, _expected_size=size)
            for name, size in self._list_with_sizes(prefix, DATA_SUFFIXES)
        ]

    def load(
        self,
        blob_name: str,
        columns: list[str] | None = None,
        cache_dir: str | Path | None = None,
        **read_kwargs: Any,
    ) -> pd.DataFrame:
        """Load a single Parquet or CSV file into a pandas DataFrame.

        The format is chosen from the file extension (``.csv`` is read with
        :func:`pandas.read_csv`, anything else with :func:`pandas.read_parquet`).

        Args:
            blob_name: Path of the file, relative to the data folder.
            columns: Subset of columns to read.
            cache_dir: If set, the file is downloaded here (and reused on
                later calls) instead of being read in memory only.
            **read_kwargs: Passed through to the pandas reader
                (e.g. ``parse_dates=["timestamp"]`` for CSV).
        """
        return self._load(blob_name, None, columns, cache_dir, read_kwargs)

    def load_many(
        self,
        prefix: str = "",
        columns: list[str] | None = None,
        cache_dir: str | Path | None = None,
        **read_kwargs: Any,
    ) -> pd.DataFrame:
        """Load and concatenate every data file (Parquet or CSV) under ``prefix``.

        Hive-style partition folders (e.g. ``year=2024/month=01/``) are added
        as string columns when not already present in the file.

        Raises:
            NotFoundError: If no data files match ``prefix``.
        """
        import pandas as pd

        blobs = self._list_with_sizes(prefix, DATA_SUFFIXES)
        if not blobs:
            raise NotFoundError(
                f"No .parquet or .csv files found under prefix {prefix!r}"
            )
        frames = [
            self._load(name, size, columns, cache_dir, read_kwargs)
            for name, size in blobs
        ]
        return pd.concat(frames, ignore_index=True)

    def _load(
        self,
        blob_name: str,
        size: int | None,
        columns: list[str] | None,
        cache_dir: str | Path | None,
        read_kwargs: dict[str, Any],
    ) -> pd.DataFrame:
        import pandas as pd

        source: Path | io.BytesIO
        if cache_dir is not None:
            source = self.download(blob_name, cache_dir, _expected_size=size)
        else:
            source = io.BytesIO(self._read_bytes(blob_name))
        if blob_name.lower().endswith(CSV_SUFFIX):
            df = pd.read_csv(source, usecols=columns, **read_kwargs)
        else:
            df = pd.read_parquet(source, columns=columns, **read_kwargs)
        return _add_partition_columns(df, blob_name)


# =============================================================================
# Module-level convenience functions
# =============================================================================


def list_files(
    prefix: str = "",
    suffix: str | tuple[str, ...] = DATA_SUFFIXES,
    sas_token: str | None = None,
    sas_url: str | None = None,
) -> list[str]:
    """List smart meter files under ``prefix``. See :meth:`SmartMeterClient.list_files`."""
    return SmartMeterClient(sas_token, sas_url).list_files(prefix, suffix)


def file_sizes(
    prefix: str = "",
    sas_token: str | None = None,
    sas_url: str | None = None,
) -> dict[str, int]:
    """File sizes in bytes under ``prefix``. See :meth:`SmartMeterClient.file_sizes`."""
    return SmartMeterClient(sas_token, sas_url).file_sizes(prefix)


def preview(
    blob_name: str,
    nrows: int = 10,
    sas_token: str | None = None,
    sas_url: str | None = None,
    **read_kwargs: Any,
) -> pd.DataFrame:
    """First rows of a file. See :meth:`SmartMeterClient.preview`."""
    return SmartMeterClient(sas_token, sas_url).preview(blob_name, nrows, **read_kwargs)


def download(
    blob_name: str,
    dest_dir: str | Path = "smart_meter_data",
    overwrite: bool = False,
    sas_token: str | None = None,
    sas_url: str | None = None,
) -> Path:
    """Download one file. See :meth:`SmartMeterClient.download`."""
    return SmartMeterClient(sas_token, sas_url).download(blob_name, dest_dir, overwrite)


def download_all(
    prefix: str = "",
    dest_dir: str | Path = "smart_meter_data",
    overwrite: bool = False,
    sas_token: str | None = None,
    sas_url: str | None = None,
) -> list[Path]:
    """Download all data files under ``prefix``. See :meth:`SmartMeterClient.download_all`."""
    return SmartMeterClient(sas_token, sas_url).download_all(
        prefix, dest_dir, overwrite
    )


def load(
    blob_name: str,
    columns: list[str] | None = None,
    cache_dir: str | Path | None = None,
    sas_token: str | None = None,
    sas_url: str | None = None,
    **read_kwargs: Any,
) -> pd.DataFrame:
    """Load one Parquet or CSV file as a DataFrame. See :meth:`SmartMeterClient.load`."""
    return SmartMeterClient(sas_token, sas_url).load(
        blob_name, columns, cache_dir, **read_kwargs
    )


def load_many(
    prefix: str = "",
    columns: list[str] | None = None,
    cache_dir: str | Path | None = None,
    sas_token: str | None = None,
    sas_url: str | None = None,
    **read_kwargs: Any,
) -> pd.DataFrame:
    """Load all data files under ``prefix``. See :meth:`SmartMeterClient.load_many`."""
    return SmartMeterClient(sas_token, sas_url).load_many(
        prefix, columns, cache_dir, **read_kwargs
    )


__all__ = [
    "DEFAULT_URL",
    "SAS_TOKEN_ENV_VAR",
    "SAS_URL_ENV_VAR",
    "URL_ENV_VAR",
    "SmartMeterClient",
    "download",
    "download_all",
    "file_sizes",
    "list_files",
    "load",
    "load_many",
    "preview",
]
