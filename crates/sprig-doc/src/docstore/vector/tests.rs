#![allow(clippy::unwrap_used, clippy::float_cmp)]

use bson::{Bson, doc};

use super::*;
use crate::docstore::catalog::CollMeta;
use crate::docstore::layout;

fn def(sim: &str) -> Document {
    doc! {"fields": [
        {"type": "vector", "path": "v", "numDimensions": 3, "similarity": sim},
        {"type": "filter", "path": "cat"},
    ]}
}

fn code_of<T: std::fmt::Debug>(r: Result<T, MongoError>) -> i32 {
    r.unwrap_err().code
}

#[test]
fn definitions_parse_and_refuse_as_atlas_documents_them() {
    let d = SearchDef::parse(&def("cosine")).unwrap();
    assert_eq!(d.vectors.len(), 1);
    assert_eq!(d.vectors[0].dims, 3);
    assert_eq!(d.vectors[0].similarity, Similarity::Cosine);
    assert_eq!(
        (d.vectors[0].max_edges, d.vectors[0].edge_candidates),
        (16, 100)
    );
    assert_eq!(d.filters, ["cat"]);
    assert!(!d.raw_dot);
    let h = SearchDef::parse(&doc! {"fields": [{"type": "vector", "path": "a.b", "numDimensions": 16,
        "similarity": "euclidean", "quantization": "binary", "hnswOptions": {"maxEdges": 32, "numEdgeCandidates": 400}}]})
    .unwrap();
    assert_eq!(
        (h.vectors[0].max_edges, h.vectors[0].edge_candidates),
        (32, 400)
    );
    let raw = SearchDef::parse(
        &doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 2,
        "similarity": "dotProduct"}], "sprigDotProduct": "raw"},
    )
    .unwrap();
    assert!(raw.raw_dot);
    for bad in [
        doc! {},
        doc! {"fields": []},
        doc! {"fields": [{"type": "filter", "path": "x"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 0, "similarity": "cosine"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 8193, "similarity": "cosine"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 2.5, "similarity": "cosine"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "l2"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 12, "similarity": "cosine", "quantization": "binary"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine", "hnswOptions": {"maxEdges": 8}}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine", "hnswOptions": {"numEdgeCandidates": 5000}}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine", "indexingMethod": "flat", "hnswOptions": {}}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine"}, {"type": "filter", "path": "v"}]},
        doc! {"fields": [{"type": "vector", "path": "$v", "numDimensions": 3, "similarity": "cosine"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine", "extra": 1}]},
        doc! {"fields": [{"type": "geo", "path": "v"}]},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine"}], "x": 1},
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine"}], "sprigDotProduct": "fast"},
    ] {
        assert_eq!(code_of(SearchDef::parse(&bad)), code::BAD_VALUE, "{bad}");
    }
    for unsupported in [
        doc! {"fields": [{"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine"}], "nestedRoot": "parts"},
        doc! {"fields": [{"type": "autoEmbed", "path": "t"}]},
    ] {
        assert_eq!(
            code_of(SearchDef::parse(&unsupported)),
            code::SPRIG_DOC_FEATURE_UNSUPPORTED
        );
    }
}

#[test]
fn graphs_are_kept_for_hnsw_fields_except_raw_dot_products() {
    let mk = |d: Document| SearchIndexMeta {
        id: "x".into(),
        name: "vx".into(),
        slot: 3,
        def: SearchDef::parse(&d).unwrap(),
        definition: d,
    };
    let ix = mk(doc! {"fields": [
        {"type": "vector", "path": "a", "numDimensions": 4, "similarity": "euclidean"},
        {"type": "vector", "path": "b", "numDimensions": 4, "similarity": "dotProduct"},
        {"type": "vector", "path": "c", "numDimensions": 4, "similarity": "cosine", "indexingMethod": "flat"},
    ]});
    let g = ix.graphs();
    assert_eq!(g.len(), 2);
    assert_eq!(
        (g[0].slot, g[0].cosine, g[0].path.as_str()),
        (48, false, "a")
    );
    assert_eq!(
        (g[1].slot, g[1].cosine, g[1].path.as_str()),
        (49, true, "b")
    );
    let raw = mk(
        doc! {"fields": [{"type": "vector", "path": "a", "numDimensions": 4, "similarity": "dotProduct"}],
        "sprigDotProduct": "raw"},
    );
    assert!(raw.graphs().is_empty());
}

#[test]
fn stages_parse_with_atlas_limits() {
    let ok = VectorSearch::parse(&Bson::Document(doc! {"index": "vx", "path": "v",
    "queryVector": [1, 2.5, -3i64], "numCandidates": 50, "limit": 5, "filter": {"cat": "a"}}))
    .unwrap();
    assert_eq!(ok.query, [1.0, 2.5, -3.0]);
    assert_eq!(
        (ok.num_candidates, ok.limit, ok.exact),
        (Some(50), 5, false)
    );
    let ex = VectorSearch::parse(&Bson::Document(
        doc! {"index": "vx", "path": "v", "queryVector": [1.0], "exact": true, "limit": 10_000},
    ))
    .unwrap();
    assert!(ex.exact);
    // numCandidates left out: twenty per result, at most 10,000.
    let d = VectorSearch::parse(&Bson::Document(
        doc! {"index": "vx", "path": "v", "queryVector": [1.0], "limit": 7},
    ))
    .unwrap();
    assert_eq!(d.candidates(), 140);
    let f32v = bson::binary::Vector::Float32(vec![0.5, 1.5]);
    let b = VectorSearch::parse(&Bson::Document(doc! {"index": "vx", "path": "v",
    "queryVector": Bson::Binary(Binary::from(&f32v)), "numCandidates": 2, "limit": 1}))
    .unwrap();
    assert_eq!(b.query, [0.5, 1.5]);
    let i8v = bson::binary::Vector::Int8(vec![-1, 2]);
    let b = VectorSearch::parse(&Bson::Document(doc! {"index": "vx", "path": "v",
    "queryVector": Bson::Binary(Binary::from(&i8v)), "exact": true, "limit": 1}))
    .unwrap();
    assert_eq!(b.query, [-1.0, 2.0]);
    let base = doc! {"index": "vx", "path": "v", "queryVector": [1.0, 2.0]};
    let with = |extra: Document| {
        let mut d = base.clone();
        d.extend(extra);
        VectorSearch::parse(&Bson::Document(d))
    };
    assert_eq!(
        code_of(with(doc! {"limit": 0, "numCandidates": 5})),
        LIMIT_INVALID
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1.5, "numCandidates": 5})),
        LIMIT_INVALID
    );
    assert_eq!(
        code_of(with(doc! {"limit": 10, "numCandidates": 5})),
        LIMIT_INVALID
    );
    assert_eq!(
        code_of(with(doc! {"limit": 10, "numCandidates": 10_001})),
        LIMIT_INVALID
    );
    assert_eq!(
        code_of(with(doc! {"limit": 10_001, "exact": true})),
        LIMIT_INVALID
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "exact": true, "numCandidates": 5})),
        code::BAD_VALUE
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "exact": 1})),
        code::BAD_VALUE
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "bogus": 1})),
        code::BAD_VALUE
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "filter": 3})),
        code::BAD_VALUE
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "parentFilter": {}})),
        code::SPRIG_DOC_FEATURE_UNSUPPORTED
    );
    assert_eq!(
        code_of(with(doc! {"limit": 1, "returnStoredSource": true})),
        code::SPRIG_DOC_FEATURE_UNSUPPORTED
    );
    assert!(
        with(doc! {"limit": 1, "returnStoredSource": false, "searchNodePreference": {"key": "a"}})
            .is_ok()
    );
    let bits =
        bson::binary::Vector::PackedBit(bson::binary::PackedBitVector::new(vec![1], 0).unwrap());
    assert_eq!(
        code_of(VectorSearch::parse(&Bson::Document(
            doc! {"index": "vx", "path": "v",
            "queryVector": Bson::Binary(Binary::from(&bits)), "exact": true, "limit": 1}
        ))),
        code::SPRIG_DOC_FEATURE_UNSUPPORTED
    );
    for q in [
        Bson::Array(vec![]),
        Bson::String("x".into()),
        Bson::Array(vec![Bson::String("a".into())]),
    ] {
        let r = VectorSearch::parse(&Bson::Document(
            doc! {"index": "vx", "path": "v", "queryVector": q, "exact": true, "limit": 1},
        ));
        assert!(r.is_err());
    }
    assert_eq!(
        code_of(VectorSearch::parse(&Bson::Int32(1))),
        code::FAILED_TO_PARSE
    );
    assert_eq!(
        code_of(VectorSearch::parse(&Bson::Document(
            doc! {"path": "v", "queryVector": [1], "exact": true, "limit": 1}
        ))),
        code::BAD_VALUE
    );
}

#[test]
fn filters_take_atlas_operators_on_declared_fields_only() {
    let declared = vec!["cat".to_owned(), "year".to_owned(), "a.b".to_owned()];
    for ok in [
        doc! {},
        doc! {"cat": "x"},
        doc! {"cat": {"$eq": "x"}, "year": {"$gte": 1999, "$lt": 2005}},
        doc! {"$and": [{"cat": "x"}, {"year": {"$in": [1, 2]}}]},
        doc! {"$or": [{"cat": {"$ne": "x"}}, {"a.b": {"$exists": true}}]},
        doc! {"$nor": [{"year": {"$nin": [3]}}]},
        doc! {"year": {"$not": {"$gt": 4}}},
        doc! {"cat": {"k": 1}},
    ] {
        check_filter(&ok, &declared, "vx").unwrap_or_else(|e| panic!("{ok}: {e:?}"));
    }
    for (bad, want) in [
        (doc! {"other": 1}, FILTER_NOT_INDEXED),
        (
            doc! {"$and": [{"cat": 1}, {"other": 2}]},
            FILTER_NOT_INDEXED,
        ),
        (doc! {"cat": {"$regex": "a"}}, code::BAD_VALUE),
        (doc! {"cat": {"$elemMatch": {"$gt": 1}}}, code::BAD_VALUE),
        (doc! {"$expr": {"$eq": [1, 1]}}, code::BAD_VALUE),
        (doc! {"$text": {"$search": "a"}}, code::BAD_VALUE),
        (doc! {"$and": []}, code::BAD_VALUE),
        (doc! {"year": {"$in": 3}}, code::BAD_VALUE),
        (doc! {"year": {"$not": 3}}, code::BAD_VALUE),
    ] {
        assert_eq!(
            check_filter(&bad, &declared, "vx").unwrap_err().code,
            want,
            "{bad}"
        );
    }
}

#[test]
fn stored_vectors_read_as_documents_do() {
    let f32v = bson::binary::Vector::Float32(vec![1.0, 2.0, 3.0]);
    let cases: Vec<(Document, Option<Vec<f32>>)> = vec![
        (doc! {"v": [1, 2.0, 3i64]}, Some(vec![1.0, 2.0, 3.0])),
        (
            doc! {"v": Bson::Binary(Binary::from(&f32v))},
            Some(vec![1.0, 2.0, 3.0]),
        ),
        (doc! {"v": [1, 2]}, None),
        (doc! {"v": [1, 2, 3, 4]}, None),
        (doc! {"v": [1, "x", 3]}, None),
        (doc! {"v": [1.0, f64::NAN, 3.0]}, None),
        (doc! {"v": [1.0, 1e300, 3.0]}, None),
        (doc! {"v": "abc"}, None),
        (doc! {"w": [1, 2, 3]}, None),
        (doc! {"v": [0, 0, 0]}, Some(vec![0.0, 0.0, 0.0])),
    ];
    for (d, want) in cases {
        let mut raw = vec![1u8];
        d.to_writer(&mut raw).unwrap();
        assert_eq!(vector_in(&d, "v", 3, false), want, "{d}");
        assert_eq!(stored_vector(&raw, "v", 3, false), want, "{d}");
    }
    // A zero vector has no direction: out of cosine indexes.
    let z = doc! {"v": [0, 0, 0]};
    let mut raw = vec![1u8];
    z.to_writer(&mut raw).unwrap();
    assert_eq!(vector_in(&z, "v", 3, true), None);
    assert_eq!(stored_vector(&raw, "v", 3, true), None);
    // Dotted paths go through embedded documents, not arrays.
    let n = doc! {"a": {"b": [1, 2, 3]}, "c": [{"b": [1, 2, 3]}]};
    let mut raw = vec![1u8];
    n.to_writer(&mut raw).unwrap();
    assert_eq!(
        stored_vector(&raw, "a.b", 3, true),
        Some(vec![1.0, 2.0, 3.0])
    );
    assert_eq!(vector_in(&n, "a.b", 3, true), Some(vec![1.0, 2.0, 3.0]));
    assert_eq!(stored_vector(&raw, "c.b", 3, true), None);
    assert_eq!(vector_in(&n, "c.b", 3, true), None);
}

#[test]
fn distances_and_scores() {
    let e = Rank::of(Similarity::Euclidean, false);
    assert_eq!(e.distance(&[0.0, 0.0], &[3.0, 4.0]), 5.0);
    assert_eq!(e.score(5.0), 1.0 / 6.0);
    let c = Rank::of(Similarity::Cosine, false);
    assert!((c.distance(&[1.0, 0.0], &[0.0, 2.0]) - 1.0).abs() < 1e-12);
    assert!(c.distance(&[1.0, 1.0], &[2.0, 2.0]).abs() < 1e-12);
    assert!((c.score(c.distance(&[1.0, 0.0], &[-1.0, 0.0]))).abs() < 1e-12);
    assert!((c.score(c.distance(&[1.0, 0.0], &[1.0, 0.0])) - 1.0).abs() < 1e-12);
    // dotProduct is cosine by default.
    assert_eq!(Rank::of(Similarity::DotProduct, false), Rank::Cosine);
    let d = Rank::of(Similarity::DotProduct, true);
    assert_eq!(d.distance(&[1.0, 2.0], &[3.0, 4.0]), -11.0);
    assert_eq!(d.score(-0.5), 0.75);
}

#[test]
fn records_keep_search_indexes_and_old_records_read_without_them() {
    let mut m = CollMeta::new("d", "c", 7, Document::new());
    let old = m.to_record();
    assert!(!old.contains_key("search_indexes"));
    let back = CollMeta::from_record("d", "c", &old).unwrap();
    assert!(back.search_indexes.is_empty());
    assert_eq!(back.next_search, 1);
    m.search_indexes.push(SearchIndexMeta {
        id: "abc".into(),
        name: "vx".into(),
        slot: 1,
        def: SearchDef::parse(&def("euclidean")).unwrap(),
        definition: def("euclidean"),
    });
    m.next_search = 2;
    let r = m.to_record();
    let back = CollMeta::from_record("d", "c", &r).unwrap();
    assert_eq!(back.search_indexes.len(), 1);
    assert_eq!(back.search_indexes[0].name, "vx");
    assert_eq!(back.search_indexes[0].definition, def("euclidean"));
    assert_eq!(back.next_search, 2);
    // Every index dropped: the slot counter stays.
    m.search_indexes.clear();
    let back = CollMeta::from_record("d", "c", &m.to_record()).unwrap();
    assert_eq!(back.next_search, 2);
}

#[test]
fn best_keeps_the_nearest_with_ties_by_key() {
    let mut b = Best::new(3);
    for (d, k) in [(5.0, 1u8), (1.0, 2), (3.0, 3), (1.0, 0), (9.0, 4), (2.0, 5)] {
        b.offer(Hit {
            distance: d,
            key: vec![k],
            doc: Document::new(),
        });
    }
    let got: Vec<(f64, u8)> = b
        .into_sorted()
        .iter()
        .map(|h| (h.distance, h.key[0]))
        .collect();
    assert_eq!(got, [(1.0, 0), (1.0, 2), (2.0, 5)]);
}

#[test]
fn search_stages_are_found_in_sub_pipelines() {
    let p = [doc! {"$match": {}}, doc! {"$vectorSearch": {}}];
    assert_eq!(search_stage_in(&p), Some("$vectorSearch"));
    assert_eq!(search_stage_in(&[doc! {"$match": {}}]), None);
    let f = doc! {"$facet": {"a": [{"$count": "n"}], "b": [{"$listSearchIndexes": {}}]}};
    assert_eq!(check_facet(&f).unwrap_err().code, 40600);
    assert!(check_facet(&doc! {"$facet": {"a": [{"$count": "n"}]}}).is_ok());
}

fn meta(id: &str, name: &str, slot: u16, d: &Document) -> SearchIndexMeta {
    SearchIndexMeta {
        id: id.into(),
        name: name.into(),
        slot,
        def: SearchDef::parse(d).unwrap(),
        definition: d.clone(),
    }
}

#[test]
fn records_keep_the_checked_form_and_read_it_back_without_the_parser() {
    let d = doc! {"fields": [
        {"type": "vector", "path": "a.v", "numDimensions": 24, "similarity": "dotProduct",
         "hnswOptions": {"maxEdges": 32, "numEdgeCandidates": 400}},
        {"type": "vector", "path": "w", "numDimensions": 3, "similarity": "euclidean", "indexingMethod": "flat"},
        {"type": "filter", "path": "cat"},
    ], "sprigDotProduct": "raw"};
    let m = meta("abc", "vx", 3, &d);
    let r = m.to_record();
    let checked = r.get_document("checked").unwrap();
    assert_eq!(checked.get_i32("v").unwrap(), CHECKED_VERSION);
    assert_eq!(SearchDef::from_checked(checked).unwrap(), m.def);
    assert_eq!(SearchIndexMeta::from_record(&r).unwrap().def, m.def);
    // A definition a later parser refuses (here: a field it doesn't know)
    // still loads from the checked form, unchanged.
    let mut r2 = r.clone();
    let mut sent = d.clone();
    sent.insert("someFutureField", true);
    assert!(SearchDef::parse(&sent).is_err());
    r2.insert("definition", sent.clone());
    let back = SearchIndexMeta::from_record(&r2).unwrap();
    assert_eq!(back.def, m.def);
    assert_eq!(back.definition, sent);
    // A checked form of another version (a newer build's) is not trusted:
    // the definition is checked again.
    let mut r3 = r.clone();
    let mut c3 = checked.clone();
    c3.insert("v", CHECKED_VERSION + 1);
    c3.insert("vectors", Bson::Array(Vec::new()));
    r3.insert("checked", c3);
    assert_eq!(SearchIndexMeta::from_record(&r3).unwrap().def, m.def);
    // A damaged checked form: the same.
    let mut r4 = r.clone();
    r4.insert(
        "checked",
        doc! {"v": CHECKED_VERSION, "vectors": [{"path": "a.v"}]},
    );
    assert_eq!(SearchIndexMeta::from_record(&r4).unwrap().def, m.def);
}

#[test]
fn old_records_today_s_checks_refuse_still_load() {
    // An entry written before the checked form, whose definition today's
    // checks refuse: read leniently, and its collection still loads.
    let sent = doc! {"fields": [
        {"type": "vector", "path": "v", "numDimensions": 3, "similarity": "cosine",
         "hnswOptions": {"maxEdges": 999}, "newOption": 1},
        {"type": "vector", "path": "bad", "numDimensions": 0, "similarity": "cosine"},
        {"type": "filter", "path": "cat", "extra": true},
        {"type": "somethingNew", "path": "x"},
    ], "newTopLevel": {}};
    assert!(SearchDef::parse(&sent).is_err());
    let entry = doc! {"id": "abc", "name": "vx", "slot": 1, "type": "vectorSearch", "definition": sent.clone()};
    let back = SearchIndexMeta::from_record(&entry).unwrap();
    assert_eq!(back.def.vectors.len(), 1);
    let v = &back.def.vectors[0];
    assert_eq!(
        (v.path.as_str(), v.dims, v.similarity),
        ("v", 3, Similarity::Cosine)
    );
    assert_eq!((v.max_edges, v.edge_candidates), (16, 100));
    assert_eq!(back.def.filters, ["cat"]);
    assert_eq!(back.definition, sent);
    let mut c = CollMeta::new("d", "c", 7, Document::new());
    c.next_search = 2;
    let mut rec = c.to_record();
    rec.insert("search_indexes", vec![Bson::Document(entry)]);
    let loaded = CollMeta::from_record("d", "c", &rec).unwrap();
    assert_eq!(loaded.search_indexes.len(), 1);
    // Nothing usable at all: the index still loads, with no vector field.
    let none = doc! {"id": "d", "name": "n", "slot": 2, "definition": {"fields": "?"}};
    assert!(
        SearchIndexMeta::from_record(&none)
            .unwrap()
            .def
            .vectors
            .is_empty()
    );
    // An entry written today: the same definition as checked then.
    let ok = meta("e", "ok", 3, &def("euclidean"));
    assert_eq!(
        SearchIndexMeta::from_record(&ok.to_record()).unwrap().def,
        SearchDef::parse(&def("euclidean")).unwrap()
    );
}

#[test]
fn an_index_named_by_name_and_id_matches_both() {
    let a = meta("id-a", "a", 1, &def("cosine"));
    assert!(a.is((Some("a"), None)));
    assert!(a.is((None, Some("id-a"))));
    assert!(a.is((Some("a"), Some("id-a"))));
    assert!(!a.is((Some("a"), Some("id-b"))));
    assert!(!a.is((Some("b"), Some("id-a"))));
    assert!(!a.is((None, None)));
}

#[test]
fn a_graph_is_stale_only_when_the_read_knows_it_went() {
    let base = layout::Space::new(9, 1).object;
    let mut cat = GraphCatalog {
        next_object: base + 3,
        colls: std::collections::HashMap::new(),
    };
    let ix = meta("i", "vx", 2, &def("cosine"));
    cat.colls.insert(
        base,
        CollGraphs {
            graphs: ix.graphs(),
            next_slot: 3 * 16,
        },
    );
    cat.colls.insert(
        base + 1,
        CollGraphs {
            graphs: Vec::new(),
            next_slot: 0,
        },
    );
    let slot = ix.graphs()[0].slot;
    assert_eq!(slot, 32);
    // Named by the record: kept.
    assert!(!cat.is_stale(base, slot));
    // An older slot (dropped or redefined): stale.
    assert!(cat.is_stale(base, 16));
    // A slot past the read (a definition made after it): kept.
    assert!(!cat.is_stale(base, 48));
    // A record this build couldn't read: kept.
    assert!(!cat.is_stale(base + 1, 16));
    // A collection the records no longer have: stale; one made after the
    // read: kept.
    assert!(cat.is_stale(base + 2, 16));
    assert!(!cat.is_stale(base + 3, 16));
}
