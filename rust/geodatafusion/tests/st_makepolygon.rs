use datafusion::prelude::SessionContext;
use geoarrow_schema::Crs;

async fn query_wkt(sql: &str) -> String {
    let ctx = SessionContext::new();
    geodatafusion::register(&ctx);
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let batch = &batches[0];
    let array = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    array.value(0).to_string()
}

#[tokio::test]
async fn make_polygon_from_closed_shell() {
    let wkt = query_wkt(
        "SELECT ST_AsText(ST_MakePolygon(ST_GeomFromText('LINESTRING(0 0, 1 0, 1 1, 0 1, 0 0)')))",
    )
    .await;
    assert_eq!(wkt, "POLYGON((0 0,1 0,1 1,0 1,0 0))");
}

#[tokio::test]
async fn polygon_sets_srid() {
    let ctx = SessionContext::new();
    geodatafusion::register(&ctx);
    let df = ctx
        .sql("SELECT ST_Polygon(ST_GeomFromText('LINESTRING(0 0, 1 0, 1 1, 0 0)'), 4326) AS geom")
        .await
        .unwrap();
    let schema = df.schema().clone();
    let field = schema.field_with_name(None, "geom").unwrap();
    let geo_type = field
        .try_extension_type::<geoarrow_schema::GeometryType>()
        .unwrap();
    assert_eq!(
        geo_type.metadata().crs(),
        &Crs::from_authority_code("EPSG:4326".to_string())
    );
}

#[tokio::test]
async fn open_shell_is_rejected() {
    let ctx = SessionContext::new();
    geodatafusion::register(&ctx);
    let result = ctx
        .sql("SELECT ST_MakePolygon(ST_GeomFromText('LINESTRING(0 0, 1 0, 1 1)'))")
        .await
        .unwrap()
        .collect()
        .await;
    assert!(result.unwrap_err().to_string().contains("closed"));
}

#[tokio::test]
async fn null_shell_stays_null() {
    let ctx = SessionContext::new();
    geodatafusion::register(&ctx);
    let batches = ctx
        .sql("SELECT ST_MakePolygon(NULL) AS geom, ST_Polygon(NULL, 4326) AS geom2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for index in 0..2 {
        let field = batches[0].schema().field(index).clone();
        let array = geoarrow_array::array::GeometryArray::try_from((
            batches[0].column(index).as_ref(),
            &field,
        ))
        .unwrap();
        assert!(geoarrow_array::GeoArrowArray::is_null(&array, 0));
    }
}
