from wikistream import config


def test_default_lake_is_local(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "")
    assert config.lake_root() == (config.ROOT / "lake").as_posix()


def test_azure_lake(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "abfss://lake@acct.dfs.core.windows.net/")
    assert config.table_path("silver_recentchange") == "abfss://lake@acct.dfs.core.windows.net/silver/recentchange"
    assert config.checkpoint_path("bronze_recentchange") == (
        "abfss://lake@acct.dfs.core.windows.net/_checkpoints/bronze_recentchange"
    )


def test_relative_lake_resolves_against_repo(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "my_lake")
    assert config.lake_root() == (config.ROOT / "my_lake").as_posix()


def test_settings_have_required_sections():
    s = config.settings()
    for section in ("kafka", "producer", "streaming", "pageviews", "maintenance"):
        assert section in s
