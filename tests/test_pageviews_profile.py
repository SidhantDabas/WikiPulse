import gzip

from scripts.bronze import profile_pageviews


def test_profile_pageviews_counts_duplicates_missing_fields_and_frequencies(tmp_path):
    source = tmp_path / "pageviews-20261222-100000.gz"
    lines = [
        "en Page_A 10 100",
        "en Page_A 10 100",
        "en.m Page_A 0 0",
        " Page_B 2 0",
        "fr Page_B 1000 1000",
        "en Only_two",
        "en Page_C nope 10",
        "en Page_D -1 5",
        "en Page_E 2 3 extra",
    ]
    with gzip.open(source, "wt", encoding="utf-8") as output:
        output.write("\n".join(lines) + "\n")

    report = profile_pageviews(source)

    assert report["rows"] == {"total_lines": 9, "valid": 5, "malformed": 4}
    assert report["missing_field_counts"] == {
        "domain_code": 1,
        "response_bytes": 1,
        "view_count": 1,
    }
    assert report["missing_field_fractions"]["domain_code"] == 1 / 9
    assert report["invalid_value_counts"] == {"view_count": 2}
    assert report["domain_row_counts"] == {"<missing>": 1, "en": 2, "en.m": 1, "fr": 1}
    assert report["duplicates_by_domain_and_title"] == {
        "duplicate_keys": 1,
        "extra_rows": 1,
        "extra_rows_fraction": 0.2,
    }
    assert report["view_count"]["frequency_buckets"] == {
        "0": 1,
        "2-9": 1,
        "10-99": 2,
        "1,000-9,999": 1,
    }


def test_profile_pageviews_counts_duplicates_with_null_domain_code(tmp_path):
    source = tmp_path / "pageviews-20261222-100000.gz"
    with gzip.open(source, "wt", encoding="utf-8") as output:
        output.write(" Page_A 3 0\n Page_A 3 0\n")

    report = profile_pageviews(source)

    assert report["rows"] == {"total_lines": 2, "valid": 2, "malformed": 0}
    assert report["domain_row_counts"] == {"<missing>": 2}
    assert report["duplicates_by_domain_and_title"] == {
        "duplicate_keys": 1,
        "extra_rows": 1,
        "extra_rows_fraction": 0.5,
    }
