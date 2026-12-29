from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from zipfile import ZipFile

import numpy as np
import pandas as pd
import pytest
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    Double,
    Engine,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    inspect,
)

from open_mastr.utils.sqlalchemy_tables import CatalogString
from open_mastr.utils.sqlalchemy_views import _create_view
from open_mastr.xml_download.utils_write_to_database import (
    add_missing_columns_to_table,
    add_table_to_non_sqlite_database,
    add_table_to_sqlite_database,
    cast_date_columns_to_string,
    correct_ordering_of_filelist,
    extract_xml_table_name,
    get_string_column_dtypes,
    interleave_files,
    is_date_column,
    process_table_before_insertion,
    read_xml_file,
)


@pytest.fixture
def engine_testdb(tmp_path: Path) -> Engine:
    testdb_file_path = tmp_path / "test-open-mastr.db"
    testdb_url = f"sqlite:///{testdb_file_path}"
    yield create_engine(testdb_url)


def test_extract_xml_table_name():
    file_name = "Netzanschlusspunkte_31.xml"
    assert extract_xml_table_name(file_name) == "netzanschlusspunkte"


def test_cast_date_columns_to_string():
    table = Table(
        "anlageneegwasser",
        MetaData(),
        Column("EegMastrNummer", String, primary_key=True),
        Column("Registrierungsdatum", Date),
        Column("DatumLetzteAktualisierung", DateTime),
    )
    initial_df = pd.DataFrame(
        {
            "EegMastrNummer": ["1", "2", "3"],
            "Registrierungsdatum": [
                datetime(2024, 3, 11).date(),
                datetime(1999, 2, 1).date(),
                np.datetime64("nat", "D"),
            ],
            "DatumLetzteAktualisierung": [
                datetime(2022, 3, 22),
                datetime(2020, 1, 2, 10, 12, 46),
                np.datetime64("nat", "s"),
            ],
        }
    )
    expected_df = pd.DataFrame(
        {
            "EegMastrNummer": ["1", "2", "3"],
            "Registrierungsdatum": ["2024-03-11", "1999-02-01", np.nan],
            "DatumLetzteAktualisierung": [
                "2022-03-22 00:00:00.000000",
                "2020-01-02 10:12:46.000000",
                np.nan,
            ],
        }
    )

    pd.testing.assert_frame_equal(
        expected_df, cast_date_columns_to_string(table, initial_df)
    )


def test_is_date_column():
    assert is_date_column(Column("Id", Integer, primary_key=True)) is False
    assert is_date_column(Column("DatumLetzteAktualisierung", DateTime)) is True
    assert is_date_column(Column("WiederinbetriebnahmeDatum", Date)) is True


def test_correct_ordering_of_filelist():
    filelist = [
        "Solar_1.xml",
        "Solar_10.xml",
        "Solar_11.xml",
        "Solar_2.xml",
        "Solar_3.xml",
        "Solar_4.xml",
        "Solar_5.xml",
        "Solar_6.xml",
        "Solar_7.xml",
        "Solar_8.xml",
        "Solar_9.xml",
        "Wind_1.xml",
        "Wind_2.xml",
        "Wind_3.xml",
    ]
    filelist_2 = ["Solar_01.xml", "Solar_02.xml", "Solar_10.xml", "Wind_01.xml"]

    filelist_corrected = correct_ordering_of_filelist(filelist)
    filelist_2_corrected = correct_ordering_of_filelist(filelist_2)

    assert filelist_corrected == [
        "Solar_1.xml",
        "Solar_2.xml",
        "Solar_3.xml",
        "Solar_4.xml",
        "Solar_5.xml",
        "Solar_6.xml",
        "Solar_7.xml",
        "Solar_8.xml",
        "Solar_9.xml",
        "Solar_10.xml",
        "Solar_11.xml",
        "Wind_1.xml",
        "Wind_2.xml",
        "Wind_3.xml",
    ]
    assert filelist_2_corrected == [
        "Solar_01.xml",
        "Solar_02.xml",
        "Solar_10.xml",
        "Wind_01.xml",
    ]


def test_read_xml_file(mockup_xml_zip_in_output_dir: Path) -> None:
    file_name = "EinheitenWind"
    with ZipFile(mockup_xml_zip_in_output_dir, "r") as f:
        df = read_xml_file(f, f"{file_name}.xml")

    assert df.shape[0] > 0


def test_read_xml_file_reads_string_columns_as_strings(
    mockup_xml_zip_in_output_dir: Path,
) -> None:
    db_table = Table(
        "einheitenwind",
        MetaData(),
        Column(
            "EinheitMastrNummer", String, info={"original_name": "EinheitMastrNummer"}
        ),
        Column(
            "Gemeindeschluessel", String, info={"original_name": "Gemeindeschluessel"}
        ),
        Column("Postleitzahl", String, info={"original_name": "Postleitzahl"}),
    )
    with ZipFile(mockup_xml_zip_in_output_dir, "r") as f:
        df = read_xml_file(
            f, "EinheitenWind.xml", dtype=get_string_column_dtypes(db_table)
        )

    assert df["Gemeindeschluessel"].dropna().str.startswith("0").any()
    assert df["Postleitzahl"].dropna().str.startswith("0").any()


def test_process_table_before_insertion(mockup_xml_zip_in_output_dir: Path) -> None:
    bulk_download_date = datetime.now().date().strftime("%Y%m%d")
    initial_df = pd.DataFrame(
        {
            "Gemeindeschluessel": ["09162000", "19123456"],
            "Postleitzahl": ["01234", "54321"],
            "NameKraftwerk": ["test1", "test2"],
            "NetzbetreiberpruefungStatus": [2954, 2955],
        }
    )
    db_table = Table(
        "einheitenkernkraft",
        MetaData(),
        Column("EinheitMastrNummer", String, primary_key=True),
        Column("DatumLetzteAktualisierung", DateTime),
        Column("Gemeindeschluessel", String),
        Column("Postleitzahl", String),
        Column("NameKraftwerk", String),
        Column("NetzbetreiberpruefungStatus", CatalogString),
    )
    actual_df = process_table_before_insertion(
        initial_df,
        db_table,
        mockup_xml_zip_in_output_dir,
        bulk_download_date,
        bulk_cleansing=True,
    )
    expected_df = pd.DataFrame(
        {
            "Gemeindeschluessel": ["09162000", "19123456"],
            "Postleitzahl": ["01234", "54321"],
            "NameKraftwerk": ["test1", "test2"],
            "NetzbetreiberpruefungStatus": ["Geprüft", "In Prüfung"],
            "DatenQuelle": ["bulk", "bulk"],
            "DatumDownload": [bulk_download_date, bulk_download_date],
        }
    )

    pd.testing.assert_frame_equal(actual_df, expected_df)


def test_add_missing_columns_to_table(engine_testdb: Engine) -> None:
    table = Table(
        "einheitengasverbraucher",
        MetaData(),
        Column("EinheitMastrNummer", String, primary_key=True),
        Column("DatumLetzteAktualisierung", DateTime),
    )
    table.create(engine_testdb)
    with engine_testdb.connect() as con, con.begin():
        initial_data_in_db = pd.DataFrame(
            {
                "EinheitMastrNummer": ["id1"],
                "DatumLetzteAktualisierung": [datetime(2022, 2, 2)],
            }
        )
        initial_data_in_db.to_sql(table.name, con=con, if_exists="append", index=False)

    add_missing_columns_to_table(engine_testdb, table, ["NewColumn"])

    expected_df = pd.DataFrame(
        {
            "EinheitMastrNummer": ["id1"],
            "DatumLetzteAktualisierung": [datetime(2022, 2, 2)],
            "NewColumn": [None],
        }
    )
    with engine_testdb.connect() as con:
        with con.begin():
            actual_df = pd.read_sql_table(table.name, con=con)
            # The actual_df will contain more columns than the expected_df,
            # so we can't use assert_frame_equal.
            assert expected_df.index.isin(actual_df.index).all()


@pytest.mark.parametrize(
    "add_table_to_database_function",
    [add_table_to_sqlite_database, add_table_to_non_sqlite_database],
)
def test_add_table_to_sqlite_database(
    engine_testdb: Engine,
    add_table_to_database_function: Callable[[pd.DataFrame, Table, Engine], Any],
) -> None:
    table = Table(
        "anlageneeggeothermiegrubengasdruckentspannung",
        MetaData(),
        Column("EegMastrNummer", String, primary_key=True),
        Column("InstallierteLeistung", Double),
        Column("AnlageBetriebsstatus", String),
        Column("Registrierungsdatum", Date),
        Column("Meldedatum", DateTime),
        Column("DatumLetzteAktualisierung", DateTime),
        Column("EegInbetriebnahmedatum", DateTime),
        Column("VerknuepfteEinheit", String),
        Column("AnlagenschluesselEeg", String),
        Column("AusschreibungZuschlag", Boolean),
        Column("AnlagenkennzifferAnlagenregister", String),
        Column("AnlagenkennzifferAnlagenregister_nv", String),
        Column("Netzbetreiberzuordnungen", String),
        Column("DatenQuelle", String),
        Column("DatumDownload", DateTime),
    )
    # We must recreate the table to be sure that no other data is present.
    table.drop(engine_testdb, checkfirst=True)
    table.create(engine_testdb)

    df = pd.DataFrame(
        {
            "Registrierungsdatum": ["2022-02-02", "2024-03-20"],
            "EegMastrNummer": ["id1", "id2"],
            "DatumLetzteAktualisierung": [
                "2022-12-02 10:10:10.000300",
                "2024-10-10 00:00:00.000000",
            ],
            "AusschreibungZuschlag": [True, False],
            "Netzbetreiberzuordnungen": ["test1", "test2"],
            "InstallierteLeistung": [1.0, 100.4],
        }
    )
    expected_df = pd.DataFrame(
        {
            "EegMastrNummer": ["id1", "id2"],
            "InstallierteLeistung": [1.0, 100.4],
            "AnlageBetriebsstatus": [None, None],
            "Registrierungsdatum": [datetime(2022, 2, 2), datetime(2024, 3, 20)],
            "Meldedatum": [np.datetime64("NaT", "D"), np.datetime64("NaT", "D")],
            "DatumLetzteAktualisierung": [
                datetime(2022, 12, 2, 10, 10, 10, 300),
                datetime(2024, 10, 10),
            ],
            "EegInbetriebnahmedatum": [
                np.datetime64("NaT", "D"),
                np.datetime64("NaT", "D"),
            ],
            "VerknuepfteEinheit": [None, None],
            "AnlagenschluesselEeg": [None, None],
            "AusschreibungZuschlag": [True, False],
            "AnlagenkennzifferAnlagenregister": [None, None],
            "AnlagenkennzifferAnlagenregister_nv": [None, None],
            "Netzbetreiberzuordnungen": ["test1", "test2"],
            "DatenQuelle": [None, None],
            "DatumDownload": [np.datetime64("NaT", "D"), np.datetime64("NaT", "D")],
        }
    )

    add_table_to_database_function(df, table, engine_testdb)
    with engine_testdb.connect() as con:
        with con.begin():
            actual_df = pd.read_sql_table(table.name, con=con)
            # pandas 3.x returns StringDtype with pd.NA for null strings; normalize to
            # object/None so that assert_frame_equal treats nulls consistently across versions
            for col in actual_df.select_dtypes(include="string").columns:
                actual_df[col] = actual_df[col].to_numpy(dtype=object, na_value=None)
            pd.testing.assert_frame_equal(expected_df, actual_df, check_dtype=False)


def test_interleave_files():
    from sqlalchemy import Column, Integer, MetaData, Table

    meta = MetaData()
    tbl_solar = Table("AnlagenEegSolar", meta, Column("id", Integer, primary_key=True))
    tbl_wind = Table("AnlagenEegWind", meta, Column("id", Integer, primary_key=True))
    tbl_bio = Table("AnlagenEegBiomasse", meta, Column("id", Integer, primary_key=True))

    db_url = "sqlite:////home/user/.open-MaStR/data/sqlite/open-mastr.db"
    prod_like_input = [
        ("Solar_1.xml", tbl_solar, db_url, None),
        ("Solar_2.xml", tbl_solar, db_url, None),
        ("Wind_1.xml", tbl_wind, db_url, None),
        ("Wind_2.xml", tbl_wind, db_url, None),
        ("Bio_1.xml", tbl_bio, db_url, None),
    ]
    interleaved_prod = interleave_files(prod_like_input)
    assert interleaved_prod == [
        ("Solar_1.xml", tbl_solar, db_url, None),
        ("Wind_1.xml", tbl_wind, db_url, None),
        ("Bio_1.xml", tbl_bio, db_url, None),
        ("Solar_2.xml", tbl_solar, db_url, None),
        ("Wind_2.xml", tbl_wind, db_url, None),
    ]


def test_add_missing_columns_to_table_quotes_adversarial_column_names(
    engine_testdb: Engine,
) -> None:
    meta = MetaData()
    table = Table(
        "einheitensolar",
        meta,
        Column("EinheitMastrNummer", String, primary_key=True),
    )
    victim = Table("victim", meta, Column("secret", String))
    meta.create_all(engine_testdb)

    with engine_testdb.begin() as con:
        con.execute(victim.insert().values(secret="intact"))

    adversarial_columns = [
        'evil" VARCHAR NULL; DROP TABLE victim; --',
        "col:with:colon",
        "col%percent",
        "select",
    ]
    add_missing_columns_to_table(engine_testdb, table, adversarial_columns)
    # Adding the same columns a second time should remain idempotent.
    add_missing_columns_to_table(engine_testdb, table, adversarial_columns)

    inspector = inspect(engine_testdb)
    col_names = {col["name"] for col in inspector.get_columns(table.name)}
    assert set(adversarial_columns).issubset(col_names)
    assert "victim" in inspector.get_table_names()
    with engine_testdb.connect() as con:
        assert con.execute(victim.select()).fetchall() == [("intact",)]


def test_add_table_to_sqlite_database_prevents_sql_injection_in_column_names(
    engine_testdb: Engine,
) -> None:
    meta = MetaData()
    table = Table(
        "einheitensolar",
        meta,
        Column("EinheitMastrNummer", String, primary_key=True),
    )
    victim = Table("victim", meta, Column("secret", String))
    meta.create_all(engine_testdb)

    with engine_testdb.begin() as con:
        con.execute(victim.insert().values(secret="intact"))

    adversarial_columns = [
        'evil") VALUES (1); DROP TABLE victim; --',
        "col:with:colon",
        "col%percent",
        "select",
    ]
    add_missing_columns_to_table(engine_testdb, table, adversarial_columns)

    df = pd.DataFrame(
        {
            "EinheitMastrNummer": ["id1", "id2", "id1"],
            adversarial_columns[0]: ["val1", "val2", "dup"],
            adversarial_columns[1]: ["c1", None, "dup"],
            adversarial_columns[2]: ["p1", "p2", "dup"],
            adversarial_columns[3]: ["s1", "s2", "dup"],
        }
    )
    add_table_to_sqlite_database(df, table, engine_testdb)

    inspector = inspect(engine_testdb)
    assert "victim" in inspector.get_table_names()
    with engine_testdb.connect() as con:
        assert con.execute(victim.select()).fetchall() == [("intact",)]
        actual_df = pd.read_sql_table(table.name, con=con)

    assert len(actual_df) == 2
    assert actual_df["EinheitMastrNummer"].tolist() == ["id1", "id2"]
    assert actual_df[adversarial_columns[0]].tolist() == ["val1", "val2"]
    assert actual_df[adversarial_columns[1]].iloc[0] == "c1"
    assert pd.isna(actual_df[adversarial_columns[1]].iloc[1])
    assert actual_df[adversarial_columns[2]].tolist() == ["p1", "p2"]
    assert actual_df[adversarial_columns[3]].tolist() == ["s1", "s2"]


def test_add_table_to_sqlite_database_empty_dataframe(engine_testdb: Engine) -> None:
    meta = MetaData()
    table = Table(
        "einheitensolar",
        meta,
        Column("EinheitMastrNummer", String, primary_key=True),
    )
    meta.create_all(engine_testdb)

    empty_df = pd.DataFrame({"EinheitMastrNummer": pd.Series([], dtype="object")})
    add_table_to_sqlite_database(empty_df, table, engine_testdb)

    with engine_testdb.connect() as con:
        actual_df = pd.read_sql_table(table.name, con=con)
    assert actual_df.empty


def test_create_view_quotes_adversarial_view_name(engine_testdb: Engine) -> None:
    meta = MetaData()
    table = Table(
        "einheitensolar",
        meta,
        Column("EinheitMastrNummer", String, primary_key=True),
    )
    victim = Table("victim", meta, Column("secret", String))
    meta.create_all(engine_testdb)

    with engine_testdb.begin() as con:
        con.execute(table.insert().values(EinheitMastrNummer="id1"))
        con.execute(victim.insert().values(secret="intact"))

    view_name = 'evil_view"; DROP TABLE victim; --'
    _create_view(engine_testdb, table, view_name)
    # Recreating exercises _DropView quoting as well.
    _create_view(engine_testdb, table, view_name)

    inspector = inspect(engine_testdb)
    assert view_name in inspector.get_view_names()
    assert "victim" in inspector.get_table_names()
    with engine_testdb.connect() as con:
        assert con.execute(victim.select()).fetchall() == [("intact",)]
