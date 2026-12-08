"""Tests for the smart meter Azure Blob (SAS) integration."""

from __future__ import annotations

import io
from types import SimpleNamespace
from typing import Any

import pytest

pd = pytest.importorskip("pandas")
pytest.importorskip("pyarrow")
pytest.importorskip("azure.storage.blob")

from azure.core.exceptions import (  # noqa: E402
    ClientAuthenticationError,
    HttpResponseError,
    ResourceNotFoundError,
)

from ukpyn.exceptions import AuthenticationError, NotFoundError, UKPNError  # noqa: E402
from ukpyn.integrations import is_available, smart_meter  # noqa: E402

SAS_TOKEN = "sv=2024-01-01&sp=rl&sig=SECRETSIG"
ROOT = "smart_meter_voltage_competition/"
DEFAULT_CONTAINER_URL = (
    f"https://ukpnoppublicdata001.blob.core.windows.net/dsodataset?{SAS_TOKEN}"
)


def _parquet(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    return buf.getvalue()


class _FakeContainer:
    """In-memory stand-in for azure.storage.blob.ContainerClient."""

    account_name = "ukpnoppublicdata001"
    container_name = "dsodataset"

    def __init__(self, blobs: dict[str, bytes]) -> None:
        self.blobs = blobs
        self.downloads: list[str] = []
        self.error: Exception | None = None
        self.url: str | None = None

    def list_blobs(self, name_starts_with: str | None = None) -> list[Any]:
        if self.error:
            raise self.error
        return [
            SimpleNamespace(name=name, size=len(data))
            for name, data in self.blobs.items()
            if name.startswith(name_starts_with or "")
        ]

    def download_blob(
        self,
        name: str,
        max_concurrency: int = 1,
        offset: int | None = None,
        length: int | None = None,
    ) -> Any:
        if self.error:
            raise self.error
        if name not in self.blobs:
            raise ResourceNotFoundError("missing")
        self.downloads.append(name)
        data = self.blobs[name]
        if offset is not None:
            data = data[offset : offset + length if length else None]
        return SimpleNamespace(readall=lambda: data)

    def get_blob_client(self, name: str) -> Any:
        return SimpleNamespace(
            get_blob_properties=lambda: SimpleNamespace(size=len(self.blobs[name]))
        )


@pytest.fixture(autouse=True)
def isolated_env(monkeypatch) -> None:
    """Ignore any developer .env file and smart meter variables."""
    monkeypatch.setattr("ukpyn.config.load_environment", lambda: None)
    for var in (
        smart_meter.SAS_TOKEN_ENV_VAR,
        smart_meter.URL_ENV_VAR,
        smart_meter.SAS_URL_ENV_VAR,
    ):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def container(monkeypatch) -> _FakeContainer:
    fake = _FakeContainer(
        {
            f"{ROOT}year=2024/month=01/part-0.parquet": _parquet(
                pd.DataFrame({"meter_id": ["a", "b"], "kwh": [1.0, 2.0]})
            ),
            f"{ROOT}year=2024/month=02/part-0.parquet": _parquet(
                pd.DataFrame({"meter_id": ["a"], "kwh": [3.0]})
            ),
            f"{ROOT}year=2024/_SUCCESS": b"",
            "other_dataset/secret.parquet": b"not ours",
        }
    )

    def build(url: str) -> _FakeContainer:
        fake.url = url
        return fake

    monkeypatch.setattr(smart_meter, "_container_client_from_url", build)
    monkeypatch.setenv(smart_meter.SAS_TOKEN_ENV_VAR, SAS_TOKEN)
    return fake


def test_is_available_when_deps_installed() -> None:
    assert is_available("smart_meter") is True


def test_missing_token_raises_authentication_error() -> None:
    with pytest.raises(AuthenticationError, match=smart_meter.SAS_TOKEN_ENV_VAR):
        smart_meter.SmartMeterClient()


def test_token_is_appended_to_default_url_and_folder_split(container) -> None:
    smart_meter.SmartMeterClient()

    assert container.url == DEFAULT_CONTAINER_URL


def test_leading_question_mark_in_token_is_accepted(container) -> None:
    smart_meter.SmartMeterClient(sas_token=f"?{SAS_TOKEN}")

    assert container.url == DEFAULT_CONTAINER_URL


def test_url_override_env_var(container, monkeypatch) -> None:
    monkeypatch.setenv(
        smart_meter.URL_ENV_VAR, "https://other.blob.core.windows.net/data/"
    )
    client = smart_meter.SmartMeterClient()

    assert container.url == f"https://other.blob.core.windows.net/data?{SAS_TOKEN}"
    assert "folder=''" in repr(client)


def test_legacy_full_sas_url_env_var_still_supported(container, monkeypatch) -> None:
    monkeypatch.delenv(smart_meter.SAS_TOKEN_ENV_VAR)
    monkeypatch.setenv(
        smart_meter.SAS_URL_ENV_VAR,
        f"https://acct.blob.core.windows.net/c/sub/dir?{SAS_TOKEN}",
    )
    client = smart_meter.SmartMeterClient()

    assert container.url == f"https://acct.blob.core.windows.net/c?{SAS_TOKEN}"
    assert "folder='sub/dir/'" in repr(client)


@pytest.mark.parametrize(
    ("url", "message"),
    [
        ("http://acct.blob.core.windows.net/c?sig=SECRETSIG", "https://"),
        ("https://acct.blob.core.windows.net/?sig=SECRETSIG", "container name"),
        ("https://acct.blob.core.windows.net/c?sv=2024&sp=rl", "missing 'sig'"),
    ],
)
def test_invalid_sas_url_rejected_without_leaking_it(url: str, message: str) -> None:
    with pytest.raises(AuthenticationError) as exc:
        smart_meter.SmartMeterClient(sas_url=url)

    assert message in str(exc.value)
    assert "SECRETSIG" not in str(exc.value)


def test_repr_hides_sas_token(container) -> None:
    text = repr(smart_meter.SmartMeterClient())
    assert "SECRETSIG" not in text
    assert "dsodataset" in text


def test_list_files_returns_sorted_parquet_only(container) -> None:
    assert smart_meter.list_files() == [
        "year=2024/month=01/part-0.parquet",
        "year=2024/month=02/part-0.parquet",
    ]
    assert "year=2024/_SUCCESS" in smart_meter.list_files(suffix="")


def test_load_returns_dataframe_with_partition_columns(container) -> None:
    df = smart_meter.load("year=2024/month=01/part-0.parquet", columns=["kwh"])

    assert list(df.columns) == ["kwh", "year", "month"]
    assert df["kwh"].tolist() == [1.0, 2.0]
    assert set(df["month"]) == {"01"}


def test_load_many_concatenates_all_files(container) -> None:
    df = smart_meter.load_many(prefix="year=2024/")

    assert len(df) == 3
    assert df["month"].tolist() == ["01", "01", "02"]


def test_load_many_no_match_raises_not_found(container) -> None:
    with pytest.raises(NotFoundError):
        smart_meter.load_many(prefix="year=1999/")


def test_csv_files_are_listed_and_loaded(container) -> None:
    container.blobs[f"{ROOT}csv/a.CSV"] = b"meter_id,kwh,voltage\na,1.5,240\n"
    container.blobs[f"{ROOT}csv/b.csv"] = b"meter_id,kwh,voltage\nb,2.5,239\n"

    assert smart_meter.list_files(prefix="csv/") == ["csv/a.CSV", "csv/b.csv"]
    df = smart_meter.load_many(prefix="csv/", columns=["meter_id", "voltage"])

    assert list(df.columns) == ["meter_id", "voltage"]
    assert df["voltage"].tolist() == [240, 239]


def test_preview_csv_reads_only_leading_bytes(container, monkeypatch) -> None:
    rows = "".join(f"m{i},{230 + i % 10}\n" for i in range(200))
    container.blobs[f"{ROOT}big.csv"] = f"meter_id,voltage\n{rows}".encode()
    monkeypatch.setattr(smart_meter, "PREVIEW_BYTES", 100)

    df = smart_meter.preview("big.csv", nrows=50)

    assert list(df.columns) == ["meter_id", "voltage"]
    assert 0 < len(df) < 50
    assert df["meter_id"].iloc[-1].startswith("m")


def test_preview_parquet_and_file_sizes(container) -> None:
    df = smart_meter.preview("year=2024/month=01/part-0.parquet", nrows=1)
    sizes = smart_meter.file_sizes(prefix="year=2024/")

    assert len(df) == 1
    assert df["month"].tolist() == ["01"]
    assert set(sizes) == {
        "year=2024/month=01/part-0.parquet",
        "year=2024/month=02/part-0.parquet",
    }


def test_cache_dir_downloads_once_and_reuses(container, tmp_path) -> None:
    first = smart_meter.load_many(prefix="year=2024/", cache_dir=tmp_path)
    second = smart_meter.load_many(prefix="year=2024/", cache_dir=tmp_path)

    pd.testing.assert_frame_equal(first, second)
    assert len(container.downloads) == 2
    assert (tmp_path / "year=2024" / "month=01" / "part-0.parquet").exists()
    assert not list(tmp_path.rglob("*.part"))


def test_download_redownloads_when_size_differs(container, tmp_path) -> None:
    name = "year=2024/month=02/part-0.parquet"
    path = smart_meter.download(name, dest_dir=tmp_path)
    path.write_bytes(b"truncated")

    smart_meter.download(name, dest_dir=tmp_path)

    assert path.read_bytes() == container.blobs[ROOT + name]
    assert container.downloads == [ROOT + name, ROOT + name]


def test_download_all_returns_local_paths(container, tmp_path) -> None:
    paths = smart_meter.download_all(dest_dir=tmp_path)

    assert [p.name for p in paths] == ["part-0.parquet", "part-0.parquet"]
    assert all(p.is_relative_to(tmp_path.resolve()) for p in paths)


def test_download_rejects_path_traversal(container, tmp_path) -> None:
    with pytest.raises(ValueError, match="outside"):
        smart_meter.download("../escape.parquet", dest_dir=tmp_path / "data")


def _http_error(status: int, code: str) -> HttpResponseError:
    err = HttpResponseError(message=f"{DEFAULT_CONTAINER_URL} failed")
    err.status_code = status
    err.error_code = code
    return err


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (ResourceNotFoundError("missing"), NotFoundError),
        (
            ClientAuthenticationError(f"{DEFAULT_CONTAINER_URL} expired"),
            AuthenticationError,
        ),
        (_http_error(403, "AuthorizationPermissionMismatch"), AuthenticationError),
        (_http_error(500, "InternalError"), UKPNError),
    ],
)
def test_azure_errors_translated_without_leaking_sas(
    container, error: Exception, expected: type[Exception]
) -> None:
    container.error = error

    with pytest.raises(expected) as exc:
        smart_meter.list_files()

    assert "SECRETSIG" not in str(exc.value)
    assert exc.value.__cause__ is None
    assert exc.value.__suppress_context__ is True
