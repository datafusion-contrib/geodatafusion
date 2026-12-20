//! Polygon constructors from a closed LineString shell.

use std::sync::{Arc, LazyLock, OnceLock};

use arrow_schema::{DataType, Field, FieldRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::scalar_doc_sections::DOC_SECTION_OTHER;
use datafusion::logical_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::scalar::ScalarValue;
use geo_traits::{CoordTrait, Dimensions, GeometryTrait, LineStringTrait};
use geoarrow_array::array::from_arrow_array;
use geoarrow_array::builder::{GeometryBuilder, PolygonBuilder};
use geoarrow_array::{GeoArrowArray, GeoArrowArrayAccessor, downcast_geoarrow_array};
use geoarrow_schema::{CoordType, Crs, GeoArrowType, GeometryType, Metadata, PolygonType};
use wkt::Wkt;
use wkt::types::{
    Coord, Dimension as WktDimension, LineString as WktLineString, Polygon as WktPolygon,
};

use crate::error::GeoDataFusionResult;

/// `ST_MakePolygon` scalar UDF implementation: creates a `Polygon` from a closed `LineString` shell.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MakePolygon {
    coord_type: CoordType,
}

impl MakePolygon {
    /// Creates a new `ST_MakePolygon` UDF instance with the specified output [`CoordType`].
    pub fn new(coord_type: CoordType) -> Self {
        Self { coord_type }
    }
}

impl Default for MakePolygon {
    fn default() -> Self {
        Self::new(Default::default())
    }
}

static MAKE_POLYGON_DOC: OnceLock<Documentation> = OnceLock::new();
static MAKE_POLYGON_SIGNATURE: LazyLock<Signature> =
    LazyLock::new(|| Signature::any(1, Volatility::Immutable));

impl ScalarUDFImpl for MakePolygon {
    fn name(&self) -> &str {
        "st_makepolygon"
    }

    fn signature(&self) -> &Signature {
        &MAKE_POLYGON_SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal("return_type".to_string()))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(return_field_impl(args, self.coord_type, false)?)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let Some(result) = crate::data_types::null_input_result(&args)? {
            return Ok(result);
        }
        Ok(make_polygon_impl(args, self.coord_type, false)?)
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(MAKE_POLYGON_DOC.get_or_init(|| {
            Documentation::builder(
                DOC_SECTION_OTHER,
                "Creates a Polygon from a closed LineString shell.",
                "ST_MakePolygon(ST_GeomFromText('LINESTRING(0 0, 1 0, 1 1, 0 0)'))",
            )
            .with_argument("shell", "closed LineString geometry")
            .with_related_udf("st_polygon")
            .with_related_udf("st_makeline")
            .build()
        }))
    }
}

/// `ST_Polygon` scalar UDF implementation: creates a `Polygon` from a closed `LineString` and an SRID.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct Polygon {
    coord_type: CoordType,
}

impl Polygon {
    /// Creates a new `ST_Polygon` UDF instance with the specified output [`CoordType`].
    pub fn new(coord_type: CoordType) -> Self {
        Self { coord_type }
    }
}

impl Default for Polygon {
    fn default() -> Self {
        Self::new(Default::default())
    }
}

static POLYGON_DOC: OnceLock<Documentation> = OnceLock::new();
static POLYGON_SIGNATURE: LazyLock<Signature> =
    LazyLock::new(|| Signature::any(2, Volatility::Immutable));

impl ScalarUDFImpl for Polygon {
    fn name(&self) -> &str {
        "st_polygon"
    }

    fn signature(&self) -> &Signature {
        &POLYGON_SIGNATURE
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal("return_type".to_string()))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(return_field_impl(args, self.coord_type, true)?)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let Some(result) = crate::data_types::null_input_result(&args)? {
            return Ok(result);
        }
        Ok(make_polygon_impl(args, self.coord_type, true)?)
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(POLYGON_DOC.get_or_init(|| {
            Documentation::builder(
                DOC_SECTION_OTHER,
                "Creates a Polygon from a closed LineString with a specified SRID.",
                "ST_Polygon(ST_GeomFromText('LINESTRING(0 0, 1 0, 1 1, 0 0)'), 4326)",
            )
            .with_argument("shell", "closed LineString geometry")
            .with_argument("srid", "integer SRID value")
            .with_related_udf("st_makepolygon")
            .with_related_udf("st_makeline")
            .build()
        }))
    }
}

fn return_field_impl(
    args: ReturnFieldArgs,
    coord_type: CoordType,
    with_srid: bool,
) -> GeoDataFusionResult<FieldRef> {
    let input_type = resolve_arg_type(args.arg_fields[0].as_ref())?;
    let metadata = output_metadata(input_type.as_ref(), &args, with_srid)?;

    if let Some(GeoArrowType::LineString(typ)) = &input_type {
        let output_type = PolygonType::new(typ.dimension(), metadata).with_coord_type(coord_type);
        return Ok(Arc::new(output_type.to_field("", true)));
    }

    let output_type = GeometryType::new(metadata).with_coord_type(coord_type);
    Ok(Arc::new(output_type.to_field("", true)))
}

fn make_polygon_impl(
    args: ScalarFunctionArgs,
    coord_type: CoordType,
    with_srid: bool,
) -> GeoDataFusionResult<ColumnarValue> {
    let input_type = resolve_arg_type(args.arg_fields[0].as_ref())?;
    // Validate the SRID argument even when the shell is null-typed.
    let metadata = output_metadata_from_args(input_type.as_ref(), &args, with_srid)?;

    let arrays = ColumnarValue::values_to_arrays(&args.args[..1])?;
    let Some(input_type) = input_type else {
        let output_type = GeometryType::new(metadata).with_coord_type(coord_type);
        let mut builder = GeometryBuilder::new(output_type);
        for _ in 0..args.number_rows {
            builder.push_null();
        }
        return Ok(builder.finish().into_array_ref().into());
    };

    let input_array = from_arrow_array(&arrays[0], &args.arg_fields[0])?;
    let input_ref = input_array.as_ref();
    let inputs = downcast_geoarrow_array!(input_ref, extract_shells)?;

    let out: Arc<dyn GeoArrowArray> = if let GeoArrowType::LineString(typ) = &input_type {
        let output_type = PolygonType::new(typ.dimension(), metadata).with_coord_type(coord_type);
        let mut builder = PolygonBuilder::new(output_type);
        for shell in &inputs {
            match shell {
                Some(shell) => builder.push_polygon(Some(shell))?,
                None => builder.push_polygon(None::<&WktPolygon>)?,
            }
        }
        Arc::new(builder.finish())
    } else {
        let output_type = GeometryType::new(metadata).with_coord_type(coord_type);
        let mut builder = GeometryBuilder::new(output_type);
        for shell in &inputs {
            match shell {
                Some(shell) => builder.push_geometry(Some(&Wkt::Polygon(shell.clone())))?,
                None => builder.push_null(),
            }
        }
        Arc::new(builder.finish())
    };

    Ok(out.into_array_ref().into())
}

fn resolve_arg_type(field: &Field) -> GeoDataFusionResult<Option<GeoArrowType>> {
    if field.data_type() == &DataType::Null {
        Ok(None)
    } else {
        Ok(Some(GeoArrowType::from_arrow_field(field)?))
    }
}

fn output_metadata(
    input_type: Option<&GeoArrowType>,
    args: &ReturnFieldArgs,
    with_srid: bool,
) -> GeoDataFusionResult<Arc<Metadata>> {
    if !with_srid {
        return Ok(input_type
            .map(|typ| typ.metadata().clone())
            .unwrap_or_default());
    }
    match args.scalar_arguments.get(1) {
        None | Some(None) | Some(Some(ScalarValue::Int64(None) | ScalarValue::Null)) => {
            Ok(input_type
                .map(|typ| typ.metadata().clone())
                .unwrap_or_default())
        }
        Some(Some(ScalarValue::Int64(Some(srid)))) => Ok(Arc::new(Metadata::new(
            Crs::from_authority_code(format!("EPSG:{srid}")),
            None,
        ))),
        _ => Err(
            DataFusionError::Execution("ST_Polygon requires an integer SRID".to_string()).into(),
        ),
    }
}

fn output_metadata_from_args(
    input_type: Option<&GeoArrowType>,
    args: &ScalarFunctionArgs,
    with_srid: bool,
) -> GeoDataFusionResult<Arc<Metadata>> {
    if !with_srid {
        return Ok(input_type
            .map(|typ| typ.metadata().clone())
            .unwrap_or_default());
    }
    match &args.args[1] {
        ColumnarValue::Scalar(ScalarValue::Int64(Some(srid))) => Ok(Arc::new(Metadata::new(
            Crs::from_authority_code(format!("EPSG:{srid}")),
            None,
        ))),
        ColumnarValue::Scalar(ScalarValue::Int64(None)) => Ok(input_type
            .map(|typ| typ.metadata().clone())
            .unwrap_or_default()),
        _ => Err(
            DataFusionError::Execution("ST_Polygon requires an integer SRID".to_string()).into(),
        ),
    }
}

fn extract_shells<'a>(
    array: &'a impl GeoArrowArrayAccessor<'a>,
) -> GeoDataFusionResult<Vec<Option<WktPolygon>>> {
    let mut shells = Vec::with_capacity(array.len());
    for item in array.iter() {
        let Some(geometry) = item else {
            shells.push(None);
            continue;
        };
        shells.push(Some(polygon_from_geometry(&geometry?)?));
    }
    Ok(shells)
}

fn polygon_from_geometry(
    geometry: &impl GeometryTrait<T = f64>,
) -> GeoDataFusionResult<WktPolygon> {
    match geometry.as_type() {
        geo_traits::GeometryType::LineString(line_string) => {
            let dimension = dimension_from_traits(line_string.dim())?;
            let coords = line_string
                .coords()
                .map(|coord| extract_coord(&coord, dimension))
                .collect::<GeoDataFusionResult<Vec<_>>>()?;
            if !coords.is_empty() {
                let first = &coords[0];
                let last = &coords[coords.len() - 1];
                if coords.len() < 4 || first.x != last.x || first.y != last.y {
                    return Err(DataFusionError::Execution(
                        "ST_MakePolygon requires a closed LINESTRING shell".to_string(),
                    )
                    .into());
                }
            }
            Ok(WktPolygon::new(
                vec![WktLineString::new(coords, dimension)],
                dimension,
            ))
        }
        geometry_type => {
            let name = match geometry_type {
                geo_traits::GeometryType::Point(_) => "POINT",
                geo_traits::GeometryType::MultiPoint(_) => "MULTIPOINT",
                geo_traits::GeometryType::Polygon(_) => "POLYGON",
                geo_traits::GeometryType::MultiLineString(_) => "MULTILINESTRING",
                geo_traits::GeometryType::MultiPolygon(_) => "MULTIPOLYGON",
                geo_traits::GeometryType::GeometryCollection(_) => "GEOMETRYCOLLECTION",
                geo_traits::GeometryType::Rect(_) => "RECT",
                geo_traits::GeometryType::Triangle(_) => "TRIANGLE",
                geo_traits::GeometryType::Line(_) => "LINE",
                geo_traits::GeometryType::LineString(_) => unreachable!(),
            };
            Err(DataFusionError::Execution(format!(
                "ST_MakePolygon requires a LINESTRING shell, got {name}"
            ))
            .into())
        }
    }
}

fn extract_coord(
    coord: &impl CoordTrait<T = f64>,
    dimension: WktDimension,
) -> GeoDataFusionResult<Coord<f64>> {
    let expected_dimensions = Dimensions::from(dimension);
    if coord.dim().size() != expected_dimensions.size() {
        return Err(DataFusionError::Execution(
            "ST_MakePolygon requires coordinates within a geometry to share the same dimension"
                .to_string(),
        )
        .into());
    }

    let z = match dimension {
        WktDimension::XYZ | WktDimension::XYZM => Some(coord.nth_or_panic(2)),
        WktDimension::XY | WktDimension::XYM => None,
    };
    let m = match dimension {
        WktDimension::XYM => Some(coord.nth_or_panic(2)),
        WktDimension::XYZM => Some(coord.nth_or_panic(3)),
        WktDimension::XY | WktDimension::XYZ => None,
    };
    Ok(Coord {
        x: coord.x(),
        y: coord.y(),
        z,
        m,
    })
}

fn dimension_from_traits(dimensions: Dimensions) -> GeoDataFusionResult<WktDimension> {
    match dimensions {
        Dimensions::Xy => Ok(WktDimension::XY),
        Dimensions::Xyz => Ok(WktDimension::XYZ),
        Dimensions::Xym => Ok(WktDimension::XYM),
        Dimensions::Xyzm => Ok(WktDimension::XYZM),
        Dimensions::Unknown(size) => Err(DataFusionError::Execution(format!(
            "ST_MakePolygon does not support {size}-dimensional coordinates"
        ))
        .into()),
    }
}
