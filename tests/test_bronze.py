import zipfile

import pytest

from fundgraveyard.bronze import read_tsv, unzip


def make_zip(folder, name, text):
    folder.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(folder / name, "w") as z:
        for member in ("sub.tsv", "scn.tsv", "num.tsv"):
            z.writestr(member, text)


def test_only_new_files_are_unzipped_and_lines_are_counted(tmp_path):
    make_zip(tmp_path / "rr1", "2011_rr1.zip", "a\tb\n1\t2\n3\t4\n")
    files = unzip(tmp_path, {("bronze_filings", "2011_rr1.zip")})
    assert {f["table"] for f in files} == {"bronze_fund_names", "bronze_numbers"}
    assert {f["rows"] for f in files} == {2}


def test_quotes_stay_as_text(spark, tmp_path):
    path = tmp_path / "2011_rr1.tsv"
    path.write_text('a\tb\n"open quote\t2\nx\t3\n')
    rows = read_tsv(spark, [{"table": "t", "path": str(path), "header": "a\tb"}]).collect()
    assert [(r.a, r.source_file) for r in rows] == [('"open quote', "2011_rr1.zip"), ("x", "2011_rr1.zip")]


def test_changed_columns_stop_the_load(spark):
    with pytest.raises(ValueError, match="Columns changed"):
        read_tsv(spark, [{"table": "t", "path": "1", "header": "a\tb"}, {"table": "t", "path": "2", "header": "b\ta"}])
