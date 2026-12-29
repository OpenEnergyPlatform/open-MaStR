# Changelog

All notable changes to this project will be documented in this file.
For each version important additions, changes and removals are listed here.

The format is inspired from [Keep a Changelog](http://keepachangelog.com/en/1.0.0/)
and the versioning aims to respect [Semantic Versioning](http://semver.org/spec/v2.0.0.html).

## [v1.X.X] - 20XX-XX-XX
### Added


### Changed
- Check for XSD update daily instead of monthly
  [#856](https://github.com/OpenEnergyPlatform/open-MaStR/pull/856)
- Add resolution to NaT timestamps in tests
  [#855](https://github.com/OpenEnergyPlatform/open-MaStR/pull/855)
- Read the XSD string columns of the bulk download as strings, so digit-only values keep leading zeros and no longer get a `.0`
  [#863](https://github.com/OpenEnergyPlatform/open-MaStR/pull/863)
- Replace hand-crafted SQL statements in SQLite bulk inserts, dynamic `ALTER TABLE` column additions, and view creation/drops with SQLAlchemy Core and dialect-quoted DDL elements to prevent SQL injection
  [#678](https://github.com/OpenEnergyPlatform/open-MaStR/issues/678)

### Removed


## [v1.1.1] - 2026-11-06
### Added
- Create xsd_update.yml
  [#837](https://github.com/OpenEnergyPlatform/open-MaStR/pull/837)
- Support XML Schema list types (`XsdList`) when generating table models from XSD documentation
  [#820](https://github.com/OpenEnergyPlatform/open-MaStR/pull/820)
- Raise `MissingMaStRAPIKeyError` in `MaStRAPI` if no API key is passed or configured
  [#838](https://github.com/OpenEnergyPlatform/open-MaStR/pull/838)
- Added translations for new columns
  [#844](https://github.com/OpenEnergyPlatform/open-MaStR/pull/844)
  [#845](https://github.com/OpenEnergyPlatform/open-MaStR/pull/845)
- Update bulk download bar using chunk length
  [#852](https://github.com/OpenEnergyPlatform/open-MaStR/pull/852)

### Changed
- Replace the partial-download zip only after every new member is complete
  [#843](https://github.com/OpenEnergyPlatform/open-MaStR/pull/843)
- Support custom PostgreSQL schema & make advanced docs clearer
  [#833](https://github.com/OpenEnergyPlatform/open-MaStR/pull/833)
- Remove max-parallel limit for github actions CI
  [#840](https://github.com/OpenEnergyPlatform/open-MaStR/pull/841)
- Update fallback XSD to the XSD provided on 2026-10-10
  [#828](https://github.com/OpenEnergyPlatform/open-MaStR/pull/826)
- Wrap table name in quotes to support non-lowercase tables in PostgreSQL
  [#834](https://github.com/OpenEnergyPlatform/open-MaStR/pull/834)
- Support space- and comma-separated catalog IDs with whitespace stripping, value deduplication, and pipe (|) delimiter during bulk cleansing
  [#819](https://github.com/OpenEnergyPlatform/open-MaStR/pull/819)
  [#821](https://github.com/OpenEnergyPlatform/open-MaStR/pull/821)
- `bump2version` now also updates the version in `.zenodo.json`
  [#816](https://github.com/OpenEnergyPlatform/open-MaStR/pull/816)
- Fix condition check that triggers the full xml_download when all tables are requested
  [#826](https://github.com/OpenEnergyPlatform/open-MaStR/pull/826)

### Removed
- `publication_date` from `.zenodo.json`, so Zenodo defaults it to the release date
   [#816](https://github.com/OpenEnergyPlatform/open-MaStR/pull/816)


## [v1.0.0] Open-MaStR stable release: SchemaSurfer - 2026-09-24
### Added
- Add script for updating fallback XSD
  [#766](https://github.com/OpenEnergyPlatform/open-MaStR/pull/766)
- Add `Mastr.generate_data_model` method that downloads the current MaStR documentation and generates SQLAlchemy tables from the XSD definitions; supports `english=True` for English column names
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Add `mastr_table_to_db_table` argument to `Mastr.download` to pass a custom database schema
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Add `alter_database_tables` argument to `Mastr.download` to prevent open-mastr from issuing DDL statements
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Add more integration tests
  [#753](https://github.com/OpenEnergyPlatform/open-MaStR/pull/753)
- Add missing english translations
  [#754](https://github.com/OpenEnergyPlatform/open-MaStR/pull/754)
- Add codemeta.json file
  [#780](https://github.com/OpenEnergyPlatform/open-MaStR/pull/780)
- Add `scripts/release_test.py` that downloads the full MaStR and runs hard-coded consistency checks
  [#793](https://github.com/OpenEnergyPlatform/open-MaStR/issues/793)
- Modernize linting setup and add pre-commit checks in CI - Remove the flake8, black and pylint configuration and development dependencies and add ruff and mypy.
  [#671](https://github.com/OpenEnergyPlatform/open-MaStR/pull/671)
- Add a link to the [MaStR data model documentation](https://openenergyplatform.github.io/mastr-docs/)
  [#808](https://github.com/OpenEnergyPlatform/open-MaStR/pull/808)

### Changed
- Update full download loading bar
  [#570](https://github.com/OpenEnergyPlatform/open-MaStR/pull/824)
- Updated docs to represent code changes of release v1.0.0
  [#810](https://github.com/OpenEnergyPlatform/open-MaStR/pull/810)
- Update the metadata for v1.0.0 release
  [#808](https://github.com/OpenEnergyPlatform/open-MaStR/pull/808)
- Raise the minimum Python version to 3.12, matching the versions tested in CI
  [#808](https://github.com/OpenEnergyPlatform/open-MaStR/pull/808)
- Name the CSV export directory after the time of the export in basic ISO format (e.g. `export-20260916T100000Z`)
  [#806](https://github.com/OpenEnergyPlatform/open-MaStR/pull/806)
- Make `release_test.py`'s `regexp` function robust against non-string columns
  [#805](https://github.com/OpenEnergyPlatform/open-MaStR/pull/805)
- Add `Ertuechtigungen.Ertuechtigungsart` to known catalog columns
  [#805](https://github.com/OpenEnergyPlatform/open-MaStR/pull/805)
- Fix `Mastr.to_csv` aborting with "Invalid isoformat string" on date values whose year is not zero-padded to four digits. Those values are now exported as empty cells with a warning instead of failing the export
  [#801](https://github.com/OpenEnergyPlatform/open-MaStR/pull/801)
- Include AnlagenStromSpeicher when passing argument "storage" to `Mastr.download` and deprecate "storage_units"
  [#799](https://github.com/OpenEnergyPlatform/open-MaStR/pull/799)
- Translate catalog category IDs for fields that are missing XSD restrictions during bulk cleansing
  [#796](https://github.com/OpenEnergyPlatform/open-MaStR/pull/796)
- Fix `Mastr.to_csv` iterating over a single table name string character by character instead of exporting the named table
  [#795](https://github.com/OpenEnergyPlatform/open-MaStR/pull/795)
- Fix table name extraction in `interleave_files` to enable parallel worker interleaving and reduce SQLite lock contention
  [#790](https://github.com/OpenEnergyPlatform/open-MaStR/pull/790)
- Fix race condition in parallel bulk XML import that resulted in silent data loss
  [#765](https://github.com/OpenEnergyPlatform/open-MaStR/pull/765)
- Add support for reading XSD files from both zipped / unzipped documentation sources
  [#761](https://github.com/OpenEnergyPlatform/open-MaStR/pull/761)
- Refactor data path configuration: remove `get_data_version_dir()`, add `MASTR_PROJECT_HOME_DIR` env var support to `get_project_home_dir()`
  [#748](https://github.com/OpenEnergyPlatform/open-MaStR/pull/748)
- Switch to dynamic table generation based on parsing of XSD files from the MaStR documentation; fall back to bundled XSD files if the downloaded documentation is invalid
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Change default table and column names to align more closely with the original MaStR export file names
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Simplify CSV export by removing cross-table joins; tables are exported as-is
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)
- Refactor test suite to run without a local MaStR bulk download
  [#749](https://github.com/OpenEnergyPlatform/open-MaStR/pull/749)
- Skip credential-dependent SOAP tests when credentials are absent
  [#749](https://github.com/OpenEnergyPlatform/open-MaStR/pull/749)
- Change default python version to 3.14
  [#753](https://github.com/OpenEnergyPlatform/open-MaStR/pull/753)
- Apply the new ruff and mypy rules to the codebase
  [#671](https://github.com/OpenEnergyPlatform/open-MaStR/pull/671)

### Removed
- Remove `Mastr.translate`; English table and column names are now available via the `english=True` parameter in `generate_data_model` and `download`
  [#718](https://github.com/OpenEnergyPlatform/open-MaStR/pull/718)

## [v0.17.4] Hotfix - 2026-07-17
### Changed
- Remove trailing white space in CITATION.cff
  [#779](https://github.com/OpenEnergyPlatform/open-MaStR/pull/779)

## [v0.17.3] Hotfix - 2026-07-17
### Changed
- Fix format of CITATION.cff file
  [#775](https://github.com/OpenEnergyPlatform/open-MaStR/pull/775)

## [v0.17.2] Hotfix - 2026-07-17
### Changed
- Fix error where tables where empty by correctly parsing comma seperated int values
  [#772](https://github.com/OpenEnergyPlatform/open-MaStR/pull/772)

## [v0.17.1] Hotfix - 2026-04-13
### Changed
- Fix broken `Mastr.to_csv` function by removing stray `**kwargs`
  [#736](https://github.com/OpenEnergyPlatform/open-MaStR/pull/736)


## [v0.17.0] Full download via SOAP API deprecation and interactive download functionality - 2026-04-02
### Added
- Add interactive download functionality for MaStR date selection
  [#696](https://github.com/OpenEnergyPlatform/open-MaStR/pull/696)
- Add trusted publishing for test releases
  [#713](https://github.com/OpenEnergyPlatform/open-MaStR/pull/713)
- Update list for english column translation
  [#715](https://github.com/OpenEnergyPlatform/open-MaStR/pull/715)
### Changed
- Replace Marktrollen with MarktakteureUndRollen
  [#722](https://github.com/OpenEnergyPlatform/open-MaStR/pull/722)
- Zero fill specific date strings
  [#728](https://github.com/OpenEnergyPlatform/open-MaStR/pull/728)

### Removed
- Deprecate and remove Soap API Download and Mirror code
  [#635](https://github.com/OpenEnergyPlatform/open-MaStR/pull/635)
- Remove duplicated code in Mastr.download
  [#727](https://github.com/OpenEnergyPlatform/open-MaStR/pull/727)


## [v0.16.1] Hotfix - 2025-12-17

### Changed
- Adapt introduction text in README and docs
  [#647](https://github.com/OpenEnergyPlatform/open-MaStR/pull/647)
- Hotfix of date selection and incorporate new url structure
  [#699](https://github.com/OpenEnergyPlatform/open-MaStR/pull/699)
- Use trusted publishing on pypi
  [#685](https://github.com/OpenEnergyPlatform/open-MaStR/pull/685)


## [v0.16.0] Partial downloads with open-MaStR PartialPumpkinPull - 2025-11-26
### Added
- Add partial bulk download
  [#652](https://github.com/OpenEnergyPlatform/open-MaStR/pull/652)
### Changed
- Updates the system_catalog dict with missing Einheittyp values
  [#653](https://github.com/OpenEnergyPlatform/open-MaStR/pull/653)
- Fix package publication workflow
  [#636](https://github.com/OpenEnergyPlatform/open-MaStR/pull/636)
- Change print statement about data cleansing
  [#650](https://github.com/OpenEnergyPlatform/open-MaStR/pull/650)
- Improve logging
  [#666](https://github.com/OpenEnergyPlatform/open-MaStR/pull/666)
- Several improvements in bulk download: Support retaining old zip bulk files;
  Prevent zip file deletion on full download; Add technology checks to full
  bulk download
  [#667](https://github.com/OpenEnergyPlatform/open-MaStR/pull/667)
- Limit number of parallel CI jobs
  [#669](https://github.com/OpenEnergyPlatform/open-MaStR/pull/669)
### Removed


## [v0.15.0] Turbo parsing with open-MaStR EasterEggspress - 2025-04-19
### Added
- Add an Issue Template for Software Release
  [#589](https://github.com/OpenEnergyPlatform/open-MaStR/pull/589)
### Changed
- Repair Header image in Readme
  [#587](https://github.com/OpenEnergyPlatform/open-MaStR/pull/587)
- Increase XML parsing speed
  [#598](https://github.com/OpenEnergyPlatform/open-MaStR/pull/598)
- Update bug issue templates
  [#593](https://github.com/OpenEnergyPlatform/open-MaStR/pull/593)
- Delete Google Fonts from Documentation Page
  [#599](https://github.com/OpenEnergyPlatform/open-MaStR/pull/599)
- Use multiprocessing to speed up parsing
  [#601](https://github.com/OpenEnergyPlatform/open-MaStR/pull/601)
- Generate multiple download links for different MaStR versions
  [#613](https://github.com/OpenEnergyPlatform/open-MaStR/pull/613)
- Add new columns `WindAnLandOderAufSee,TechnologieFlugwindenergieanlage,Flughoehe,Flugradius,ArtDerSolaranlage,SpeicherAmGleichenOrt` to `columns_to_replace.py`
  [#618](https://github.com/OpenEnergyPlatform/open-MaStR/issues/618)
- Update orm.py with new columns from new MaStR version
  [#621](https://github.com/OpenEnergyPlatform/open-MaStR/pull/621)
### Removed
- Moved old code artefacts from `scripts` folder to paper specific
  [repository](https://github.com/FlorianK13/verify-marktstammdaten)
  [#561](https://github.com/OpenEnergyPlatform/open-MaStR/pull/561)
- Remove old dependencies and broken README links
  [#619](https://github.com/OpenEnergyPlatform/open-MaStR/pull/619)


## [v0.14.5] New MaStR data model, battery export, various fixes - 2024-10-11
### Added
- Replace values in NetzbetreiberpruefungStatus with their entries from
  Katalogwerte
  [#583](https://github.com/OpenEnergyPlatform/open-MaStR/pull/583)
- Add `deleted_market_actors` to data model and prevent crash on unknown tables
  [#575](https://github.com/OpenEnergyPlatform/open-MaStR/pull/575)
- Extended documentation of data cleansing process for bulk download
  [#568](https://github.com/OpenEnergyPlatform/open-MaStR/pull/568)
- Add OFFIS eV as partner organization
  [#493](https://github.com/OpenEnergyPlatform/open-MaStR/pull/493)
### Changed
- Fix usercff workflow
  [#545](https://github.com/OpenEnergyPlatform/open-MaStR/issues/544)
- Fix docs on user-defined output path for csv, xml, database
  [#549](https://github.com/OpenEnergyPlatform/open-MaStR/issues/549)
- Set pandas version to >=2.2.2 for compatibility with numpy v2.0
  [#553](https://github.com/OpenEnergyPlatform/open-MaStR/issues/553)
- Allow to configure model/service port in `soap_api.download.MaStRAPI`
  [#556](https://github.com/OpenEnergyPlatform/open-MaStR/issues/556)
- Allow CSV export of table `storage_units`
  [#565](https://github.com/OpenEnergyPlatform/open-MaStR/pull/565)


## [v0.14.4] Release for the Journal of Open Source Software JOSS - 2024-06-07
### Added
- Extend documentation section `getting started` based on the JOSS Review [#523](https://github.com/OpenEnergyPlatform/open-MaStR/pull/523)
- Extend and repair documentation based on the JOSS Review [#527](https://github.com/OpenEnergyPlatform/open-MaStR/pull/527)
- Add issue template and workflow to populate USERS.cff [#528](https://github.com/OpenEnergyPlatform/open-MaStR/pull/529)
- Add imposter syndrom disclaimer to `CONTRIBUTING.md` [#537](https://github.com/OpenEnergyPlatform/open-MaStR/pull/537)
### Changed
- Change License identifier for pypi [#525](https://github.com/OpenEnergyPlatform/open-MaStR/pull/525)
- Change header to identify as open-mastr during http request [#526](https://github.com/OpenEnergyPlatform/open-MaStR/pull/526)
- Fixed missing call to gen_url in case first bulk download fails as xml file for today is not yet available [#534](https://github.com/OpenEnergyPlatform/open-MaStR/pull/534)
- Repair links in the documentation page [#536](https://github.com/OpenEnergyPlatform/open-MaStR/pull/536)

## [v0.14.3] Fix Pypi Release - 2024-04-24
### Added
- Add new table `changed_dso_assignment` [#510](https://github.com/OpenEnergyPlatform/open-MaStR/pull/510)
- Add deprecation warning for `MaStRMirror` and `MaStRDownload` [#492](https://github.com/OpenEnergyPlatform/open-MaStR/pull/492)
### Changed
- Change from `setup.py` to `pyproject.toml` based installation [#513](https://github.com/OpenEnergyPlatform/open-MaStR/pull/513)
### Removed
- Remove outdated and deprecated dependencies [#506](https://github.com/OpenEnergyPlatform/open-MaStR/pull/506)

## [v0.14.2] Maintenance - 2024-04-10
### Changed
- Fix and add URLs of example projects in readme [#481](https://github.com/OpenEnergyPlatform/open-MaStR/pull/481)
- No longer require web scraping for bulk download [#488](https://github.com/OpenEnergyPlatform/open-MaStR/pull/488)
- Replace deprecated pandas map function [#491](https://github.com/OpenEnergyPlatform/open-MaStR/pull/491)
- Fix the handling of corrupted xml syntax in the downloaded files [#494](https://github.com/OpenEnergyPlatform/open-MaStR/pull/494)
- Implement relevant API WSDL Patchnotes V24.1.128 [#499](https://github.com/OpenEnergyPlatform/open-MaStR/pull/499)
### Removed
- Remove unused Docker File [#501](https://github.com/OpenEnergyPlatform/open-MaStR/pull/501)


## [v0.14.1] Hotfix - 2024-01-17
### Changed
- Change data type of NetzbetreiberpruefungStatus to string [#483](https://github.com/OpenEnergyPlatform/open-MaStR/pull/483)

## [v0.14.0] Shiny New Documentation Page - 2023-11-22
### Added
- User-defined output path for csv, xml, database [#402](https://github.com/OpenEnergyPlatform/open-MaStR/pull/402)
- Add date=existing parameter to Mastr.download [#452](https://github.com/OpenEnergyPlatform/open-MaStR/pull/452)
- Update documentation and release it on mkdocs [#460](https://github.com/OpenEnergyPlatform/open-MaStR/pull/460)
- Replace values in ArtDerFlaecheIds with their entries from katalogwerte [#464](https://github.com/OpenEnergyPlatform/open-MaStR/pull/464)
- Add a Mastr.translate method for english translation [##471](https://github.com/OpenEnergyPlatform/open-MaStR/pull/471)

### Changed
- Using sphinx version <7 to build documentation [#454](https://github.com/OpenEnergyPlatform/open-MaStR/pull/454)
- Get missing column names in xml download in a robust way [#470](https://github.com/OpenEnergyPlatform/open-MaStR/pull/470)
- Adapt column names to the API web service update [#472](https://github.com/OpenEnergyPlatform/open-MaStR/pull/472)

### Removed
- Delete `on push` for github workflow [#445](https://github.com/OpenEnergyPlatform/open-MaStR/pull/445)

## [v0.13.2] Hotfix - 2023-08-07
### Changed
- Changed the name of the bulk tables for technology=gsgk [#456](https://github.com/OpenEnergyPlatform/open-MaStR/pull/456)

## [v0.13.1] Hotfix - 2023-04-11
### Added
- Add new table and new columns to the data model [#440](https://github.com/OpenEnergyPlatform/open-MaStR/pull/440)

## [v0.13.0] Maintenance release - 2023-02-16
### Added
- Add a `workflow_dispatch` to run CI pipelines from a button click [#389](https://github.com/OpenEnergyPlatform/open-MaStR/pull/389)
- Update version number with bump2version [#407](https://github.com/OpenEnergyPlatform/open-MaStR/pull/407)
- Add usage examples to Readme [#419](https://github.com/OpenEnergyPlatform/open-MaStR/pull/419)
- Check if the zipped file is corrupted [#422](https://github.com/OpenEnergyPlatform/open-MaStR/pull/422)
- Add Issue and PR Templates [#428](https://github.com/OpenEnergyPlatform/open-MaStR/pull/428)

### Changed
- Repair the csv export [#384](https://github.com/OpenEnergyPlatform/open-MaStR/pull/384)
- Refactor csv export for better maintainability [#401](https://github.com/OpenEnergyPlatform/open-MaStR/pull/401)
- Replace numeric value in hydro_extended [#392](https://github.com/OpenEnergyPlatform/open-MaStR/pull/392)
- Fix DB query errors when using SQLAlchemy v2.0 [#405](https://github.com/OpenEnergyPlatform/open-MaStR/pull/405)
- New columns introduced [#409](https://github.com/OpenEnergyPlatform/open-MaStR/pull/409)
- Replace numeric value in combustion [#413](https://github.com/OpenEnergyPlatform/open-MaStR/pull/413)
- Filenames.yml is created everytime Mastr class is called [#415](https://github.com/OpenEnergyPlatform/open-MaStR/pull/415)
- Omit connectionless DB query (SQLAlchemy v2.0 compatibility) [#421](https://github.com/OpenEnergyPlatform/open-MaStR/pull/421)

### Removed
- Option to filter & export by parameter StatistikFlag [#401](https://github.com/OpenEnergyPlatform/open-MaStR/pull/401)
- Removed unused package pynodo from dependencies [#424](https://github.com/OpenEnergyPlatform/open-MaStR/pull/424)
- Removed feature for dockered databases [#426](https://github.com/OpenEnergyPlatform/open-MaStR/pull/426)

## [v0.12.1] Patch release - 2022-11-15
### Added
- Add workflows to release on PyPI and Test-PyPI [#375](https://github.com/OpenEnergyPlatform/open-MaStR/pull/375)
### Changed
- Change error handling for missing tables in postgres [#370](https://github.com/OpenEnergyPlatform/open-MaStR/pull/370)


## [v0.12.0] Minor Release - 2022-11-07

### Added
- New table deleted_units [#360](https://github.com/OpenEnergyPlatform/open-MaStR/pull/360)
- Constants.py for central hardcoded variables [#345](https://github.com/OpenEnergyPlatform/open-MaStR/pull/345)

### Changed
- Handle case for empty list [#362](https://github.com/OpenEnergyPlatform/open-MaStR/pull/362)
- Fix bug occuring for permit and location download from the bulk download source [#358](https://github.com/OpenEnergyPlatform/open-MaStR/pull/358)
- Update documentation for readthedocs [#356](https://github.com/OpenEnergyPlatform/open-MaStR/pull/356)
- Update release procedure [#355](https://github.com/OpenEnergyPlatform/open-MaStR/pull/355)
- Update README.md to README.rst [#354](https://github.com/OpenEnergyPlatform/open-MaStR/pull/354)
- Technology parameter is renamed to data for better comprehension [#337](https://github.com/OpenEnergyPlatform/open-MaStR/pull/337)
- Update ORM and documentation according to wsdl patch V1.2.87 [#352](https://github.com/OpenEnergyPlatform/open-MaStR/pull/352)
- Date parameters are united into one parameter [#353](https://github.com/OpenEnergyPlatform/open-MaStR/pull/353)
- Dataversion folder entails export date[#347](https://github.com/OpenEnergyPlatform/open-MaStR/pull/347)

### Removed
- Removed code artefacts [#335](https://github.com/OpenEnergyPlatform/open-MaStR/pull/335)

## [v0.11.7] Patch - Hotfix - 2022-08-25
### Changed
- Fix dependencies in setup.py [#341](https://github.com/OpenEnergyPlatform/open-MaStR/pull/341)

## [v0.11.6] Patch - Hotfix - 2022-08-17
### Changed
- Repair technology paramter in API download [#327](https://github.com/OpenEnergyPlatform/open-MaStR/pull/327)


## [v0.11.5] Patch - Repair package - 2022-08-16

### Added
- Pre-commit hook for Black formatting [#312](https://github.com/OpenEnergyPlatform/open-MaStR/pull/312)

### Changed
- Use exclusively sqlalchemy for dialect-free implementation [#289](https://github.com/OpenEnergyPlatform/open-MaStR/pull/289)
- API Download: Linked units in table permit are written in comma seperated string [#302](https://github.com/OpenEnergyPlatform/open-MaStR/pull/302)
- API Download: Repaired Location download [#303](https://github.com/OpenEnergyPlatform/open-MaStR/pull/303)
- CSV export: Tables with mastr_data about power units are exported in chunks [#306](https://github.com/OpenEnergyPlatform/open-MaStR/pull/306)
- API Download: User credentials are now tested before the download starts [#309](https://github.com/OpenEnergyPlatform/open-MaStR/pull/309)

### Removed
- Delete the MastrDownloadFactory class [#292](https://github.com/OpenEnergyPlatform/open-MaStR/pull/292)


## [v0.11.4] Patch - Hotfix - 2022-07-08

### Added

### Changed
- Move function cleaned_data to data_io [#284](https://github.com/OpenEnergyPlatform/open-MaStR/pull/284)


## [v0.11.3] Patch - A data release - 2022-07-07

### Added
- Add warning message if the bulk download speed falls below a certain limit [#256](https://github.com/OpenEnergyPlatform/open-MaStR/issues/256)
- Add engine parameter for master class initialisation [#270](https://github.com/OpenEnergyPlatform/open-MaStR/pull/270)

### Changed
- Refactor code and restructure modules [#273](https://github.com/OpenEnergyPlatform/open-MaStR/pull/273)
- Fix combustion mapping [#253](https://github.com/rl-institut/super-repo/pull/253)
- Update bulk parsing order [#257](https://github.com/rl-institut/super-repo/pull/257)
- Apply csv method to all tables [#275](https://github.com/OpenEnergyPlatform/open-MaStR/pull/275)


## [v0.11.2] Patch - Patch the package - 2022-05-17

### Changed
- Update readme.md to improve PyPi release [#249](https://github.com/OpenEnergyPlatform/open-MaStR/issues/249)
- Rename branches `dev` -> `develop` and `master` -> `production`


## [v0.11.1] Patch - Make it a package - 2022-05-16

### Added
- Add files and metadata for PyPi release [#237](https://github.com/OpenEnergyPlatform/open-MaStR/issues/237)


##  [v0.11.0] Unreleased - Forces unite - 2022-05-16

The code becomes a python package and will be available on pypi.org
Additionally, a new datasource was identified and can be used: the xml bulk download.
The API was updated to the newest version and the data model was adapted.

### Added
- The class :class:`open_mastr.mastr.Matr`
  was introduced as the entrypoint for users, the API download was included in this entrypoint
  [#203](https://github.com/OpenEnergyPlatform/open-MaStR/issues/203)
- A method for downloading and parsing the xml dump from the MaStR website
  was implemented
  [#202](https://github.com/OpenEnergyPlatform/open-MaStR/issues/202)
- New data classes and attributes were introduced to orm.py
[#209](https://github.com/OpenEnergyPlatform/open-MaStR/issues/209)
- The documentation page was updated
- Unit tests were created
[#207](https://github.com/OpenEnergyPlatform/open-MaStR/issues/207)
- A CI pipeline was introduced
[#208](https://github.com/OpenEnergyPlatform/open-MaStR/issues/208)
- The metadata was updated
[#219](https://github.com/OpenEnergyPlatform/open-MaStR/issues/219)


## [v0.10.0] Unreleased - Refactoring - 2020-10-08
A complete refactoring took place! Downloading data was entirely changed; introducing layers of code and removing
duplicated code while more of less following DRY.
Moreover, post-processing was changed to be more accessible and easier to execute. For example, docker now helps to
spin up a database container.
The documention on RTD was extended, update and improved to be more helpful for new users.
Read more about the details:

### Added
- added more technologies
- added documentation for ReadTheDocs
- improved parallel download
- merged all stale branches
- The class :class:`open_mastr.soap_api.mirror.MaStRMirror`
  was introduced for mirroring MaStR data with latest updates
  [#149](https://github.com/OpenEnergyPlatform/open-MaStR/issues/149)
- Introduce project home `~/.open-MaStR/config/` [#120](https://github.com/OpenEnergyPlatform/open-MaStR/issues/120)
- Documentation of post-processing [#117](https://github.com/OpenEnergyPlatform/open-MaStR/issues/117)
- Updated documentation of downloading data
  [#124](https://github.com/OpenEnergyPlatform/open-MaStR/issues/124) which is harmonized with the other parts of docs
  and with GitHubs README [#135](https://github.com/OpenEnergyPlatform/open-MaStR/issues/135)
- Local execution of post-processing now possible, optionally in dockered database
  [#116](https://github.com/OpenEnergyPlatform/open-MaStR/issues/116)
- Post-processing adapted to CSV data from :class:`open_mastr.soap_api.mirror.MaStRMirror`
  [#172](https://github.com/OpenEnergyPlatform/open-MaStR/issues/172)
- Tests for changed download code are added [#131](https://github.com/OpenEnergyPlatform/open-MaStR/issues/131)
- Metadata added for raw data as frictionless data package
  [#160](https://github.com/OpenEnergyPlatform/open-MaStR/issues/160)
- Suffix columns instead of deferring in database CSV export
  [#157](https://github.com/OpenEnergyPlatform/open-MaStR/issues/157)
- Code examples added for :class:`open_mastr.soap_api.mirror.MaStRMirror` explaining basic use of
  mirroring database [#164](https://github.com/OpenEnergyPlatform/open-MaStR/issues/164)
- CSV file reader for MaStR raw data added
  [#181](https://github.com/OpenEnergyPlatform/open-MaStR/issues/181)
- Zenodo data upload
  [#173](https://github.com/OpenEnergyPlatform/open-MaStR/issues/173)
  and the missing LICENSE file for Zenodo is fixed in
  [#186](https://github.com/OpenEnergyPlatform/open-MaStR/issues/186)
- Add postgres database service in CI job for interacting with database in tests
  [#159](https://github.com/OpenEnergyPlatform/open-MaStR/issues/159)
- Tests for :class:`open_mastr.soap_api.mirror.MaStRMirror`
  [#191](https://github.com/OpenEnergyPlatform/open-MaStR/issues/191)
- Download functionality for Lokationen (with focus on :class:`open_mastr.soap_api.mirror.MaStRMirror`)
  [#162](https://github.com/OpenEnergyPlatform/open-MaStR/issues/162)
- The CHANGELOG is now included in the documentation

### Changed
- Download of raw data has entirely been refactored. A
  [python wrapper](https://open-mastr.readthedocs.io/en/latest/download.html#mastr-api-wrapper) for querying
  the MaStR API was introduced
  [#83](https://github.com/OpenEnergyPlatform/open-MaStR/issues/83)
- Based on that, for bulk data download,
  [MaStRDownload](https://open-mastr.readthedocs.io/en/latest/download.html#bulk-download) provides handy query
  functions for power unit data
  [#86](https://github.com/OpenEnergyPlatform/open-MaStR/issues/86). See also
  [#128](https://github.com/OpenEnergyPlatform/open-MaStR/issues/128)
- configuration through config filen in `~/.open-MaStR/config/` with less hard-coded parameters in source files
  [#120](https://github.com/OpenEnergyPlatform/open-MaStR/issues/120),
  [#112](https://github.com/OpenEnergyPlatform/open-MaStR/issues/112)
- move code into one package named `open_mastr` [#123](https://github.com/OpenEnergyPlatform/open-MaStR/issues/123)
- Switch to GitHub Actions for CI instead of Travis [#143](https://github.com/OpenEnergyPlatform/open-MaStR/issues/143)
- Fixed unexpected line breaks during CSV export that corrupted data
  [#170](https://github.com/OpenEnergyPlatform/open-MaStR/issues/170)
- Filtering of duplicates in MaStR data (see
  `MaStR help <https://www.marktstammdatenregister.de/MaStRHilfe/subpages/statistik.html>`_) got changed to filter
  units by leading three characters and select only directly entered data
  [#180](https://github.com/OpenEnergyPlatform/open-MaStR/issues/180)
- Generalize CSV reading function
  [#188](https://github.com/OpenEnergyPlatform/open-MaStR/issues/188)

### Removed
- Most of prior code for downloading data


## [v0.9.0] Initial Release - Try and Errors - 2019-12-05

### Added
- docstrings for functions
- tests
- setup.py file
- added update function (based on latest timestamp in powerunits csv)
- added wind functions
  * only download power units for wind to avoid massive download
  * changed : process units wind ("one-click solution")
- added loop to retry failed power unit downloads, currently one retry
- write failed downloads to file

### Changed
- rename `import-api` `soap_api`
- update README with instruction for tests
- update README with instruction for setup

### Removed
- unused imports
- obsolete comments

### Fixed
- power unit update
- filter technologies from power units


## [v0.8.0] 2019-09-30

### Added
- README.md
- CHANGELOG.md
- CONTRIBUTING.md
- LICENSE
- continuous integration with TravisCI (`.travis.yml`)
- linting tests and their config files (`.pylintrc` and `.flake8`)
- requirements.txt
- parallelized download for power units and solar
- utils.py for utility functions
- added storage units download
- added wind permit download
- ontology folder (#46)

### Changed
- took the code from this [repository's subfolder](https://github.com/OpenEnergyPlatform/data-preprocessing/tree/master/data-import/bnetza_mastr)
