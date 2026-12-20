# Changelog

## [0.7.0] - 2026-12-20

This release updates to DataFusion 56, Arrow 60, and GeoArrow 0.10.

### What's Changed

- Add constructors, accessors, editors, and bounding-box functions including `ST_MakeEnvelope`, `ST_MakeLine`, `ST_Force2D`, and `ST_Expand` (#130, #135, #142, #143, #151)
- Add `ST_DWithin`, pure-Rust `ST_LineMerge`, `ST_ConcaveHull`, and `ST_Perimeter` (#115, #116, #118, #149, #152, #157)
- Preserve geometry null, dimension, and layout semantics across Rust and Python APIs (#164, #166)
- Fix FlatGeobuf, GeoJSON, GeoParquet, WKT, WKB, and geometry predicate behavior (#111, #114, #121, #127, #129, #165, #167)
- Expand SQL logic tests and add a typed PostGIS differential oracle (#119, #124, #125, #126)
- Upgrade the Python binding and registration APIs for DataFusion 56 (#168)

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.6.0...v0.7.0

## [0.6.0] - 2026-10-13

This release updates to DataFusion 55, Arrow 59, and geoarrow 0.9.

### What's Changed

* ci: Set up dependabot by @kylebarron in https://github.com/datafusion-contrib/geodatafusion/pull/87
* chore(deps): bump the github-actions group with 6 updates by @dependabot[bot] in https://github.com/datafusion-contrib/geodatafusion/pull/88
* ci: Split out arrow/datafusion group in dependabot by @kylebarron in https://github.com/datafusion-contrib/geodatafusion/pull/91
* chore(deps): bump actions/setup-python from 6 to 7 in the github-actions group by @dependabot[bot] in https://github.com/datafusion-contrib/geodatafusion/pull/94
* chore(deps): Upgrade to DataFusion 55 and geoarrow 0.9 by @ianthetechie in https://github.com/datafusion-contrib/geodatafusion/pull/105

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.5.0...v0.6.0

## [0.5.0] - 2026-07-10

### What's Changed

* feat: ST_IsClosed by @oglego in https://github.com/datafusion-contrib/geodatafusion/pull/69
* chore: Update version tag and DataFusion compatibility matrix for release. by @sharkinsspatial in https://github.com/datafusion-contrib/geodatafusion/pull/70
* ci: Set up python trusted publishing by @kylebarron in https://github.com/datafusion-contrib/geodatafusion/pull/65
* fix: Merge all wheel artifacts into dist for publish discovery. by @sharkinsspatial in https://github.com/datafusion-contrib/geodatafusion/pull/72
* fix: Correct datafusion version pin range for Python. by @sharkinsspatial in https://github.com/datafusion-contrib/geodatafusion/pull/73
* chore: Python 0.3.1 release by @sharkinsspatial in https://github.com/datafusion-contrib/geodatafusion/pull/74
* fix: Correct version tag for Python release. by @sharkinsspatial in https://github.com/datafusion-contrib/geodatafusion/pull/75
* feat: Add ST_IsEmpty by @ianthetechie in https://github.com/datafusion-contrib/geodatafusion/pull/76
* feat: Add ST_LineMerge by @ianthetechie in https://github.com/datafusion-contrib/geodatafusion/pull/78
* fix: Use topological (recursive) emptiness by @ianthetechie in https://github.com/datafusion-contrib/geodatafusion/pull/80
* feat: Add ST_Dump by @ianthetechie in https://github.com/datafusion-contrib/geodatafusion/pull/81
* chore: Datafusion 54 upgrade by @kylebarron in https://github.com/datafusion-contrib/geodatafusion/pull/83

### New Contributors

* @oglego made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/69
* @ianthetechie made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/76

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.4.0...v0.5.0

## [0.4.0] - 2026-03-30

### What's Changed

* chore: Upgrade datafusion, geoarrow & other deps by @mjgarton in https://github.com/datafusion-contrib/geodatafusion/pull/67

### New Contributors

* @mjgarton made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/67

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.3.0...v0.4.0

## [0.3.0] - 2026-02-24

* feat: update to datafusion 52 by @sunng87 in https://github.com/datafusion-contrib/geodatafusion/pull/54

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.2.0...v0.3.0

## [0.2.0] - 2026-01-07

### What's Changed

* feat: disable datafusion's default features by @valkum in https://github.com/datafusion-contrib/geodatafusion/pull/49
* perf: reduce signature initialization work by @wjones127 in https://github.com/datafusion-contrib/geodatafusion/pull/52
* chore: bump datafusion to 51, arrow to 57 by @timsaucer in https://github.com/datafusion-contrib/geodatafusion/pull/50

### New Contributors

* @valkum made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/49
* @wjones127 made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/52
* @timsaucer made their first contribution in https://github.com/datafusion-contrib/geodatafusion/pull/50

**Full Changelog**: https://github.com/datafusion-contrib/geodatafusion/compare/v0.1.1...v0.2.0

## [0.1.1] - 2025-10-31

- ci: Set up crates.io trusted publishing #46
- feat: add register api to register all udfs #44
- fix(doc): fix typo in st_covers doc_example #42


## [0.1.0] - 2025-10-17

- Initial release
