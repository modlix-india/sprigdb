//! The compiled query against a brute-force check of every document: the
//! candidates always hold every match, and are the matches when `exact`.

use std::collections::HashSet;
use std::sync::Arc;

use proptest::prelude::*;

use super::*;
use crate::def::{FieldDef, FieldKind, Flavor, IndexDef, Model, Source};
use crate::innodb::{LowerFold, MemIndex, Rules};

fn an() -> Analyzer {
    Analyzer::new(Rules::default(), Arc::new(LowerFold))
}

fn def() -> IndexDef {
    let mut brand = FieldDef::new("brand", Source::Column, FieldKind::Keyword);
    brand.facet = true;
    brand.filter = true;
    let mut price = FieldDef::new("price", Source::Column, FieldKind::Number);
    price.filter = true;
    price.facet = true;
    let mut tags = FieldDef::new("tags", Source::Column, FieldKind::Keyword);
    tags.separator = Some(",".into());
    IndexDef {
        index_id: 1,
        name: "t".into(),
        db: "d".into(),
        object: "p".into(),
        object_id: 2,
        model: Model::Table,
        flavor: Flavor::Sql,
        default_analyzer: "standard".into(),
        dynamic: false,
        table: "p".into(),
        key_columns: vec!["id".into()],
        key_types: vec!["int".into()],
        tenant_name: String::new(),
        fields: vec![
            FieldDef::new("title", Source::Column, FieldKind::Text),
            FieldDef::new("body", Source::Column, FieldKind::Text),
            brand,
            price,
            tags,
        ],
        generation: 1,
        partitions: 1,
        definer_user_id: 0,
        given: serde_json::Value::Null,
        key_prefixes: Vec::new(),
    }
}

#[derive(Debug, Clone)]
struct Doc {
    title: String,
    body: String,
    brand: String,
    price: i64,
    tags: String,
    key: Key,
}

impl DocValues for Doc {
    fn values(&self, f: &FieldDef) -> Vec<Val> {
        match f.name.as_str() {
            "title" => vec![Val::Str(self.title.clone())],
            "body" => vec![Val::Str(self.body.clone())],
            "brand" => vec![Val::Str(self.brand.clone())],
            "price" => vec![Val::Int(self.price)],
            "tags" => vec![Val::Str(self.tags.clone())],
            _ => Vec::new(),
        }
    }
    fn key(&self) -> Option<&Key> {
        Some(&self.key)
    }
}

const WORDS: &[&str] = &[
    "red", "running", "shoe", "shoes", "blue", "walking", "trail", "the", "fast", "runner", "an",
    "shoelace", "kids", "road",
];

fn text() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(WORDS), 0..7).prop_map(|w| w.join(" "))
}

fn docs() -> impl Strategy<Value = Vec<Doc>> {
    prop::collection::vec(
        (
            text(),
            text(),
            prop::sample::select(&["acme", "zeta", "Acme"][..]),
            0i64..100,
            prop::sample::select(&["a,b", "B", "c, a", ""][..]),
        ),
        0..25,
    )
    .prop_map(|v| {
        v.into_iter()
            .enumerate()
            .map(|(i, (title, body, brand, price, tags))| Doc {
                title,
                body,
                brand: brand.to_owned(),
                price,
                tags: tags.to_owned(),
                key: Key::of_parts(&[crate::schema::KeyPart::Int(i64::try_from(i).unwrap())]),
            })
            .collect()
    })
}

fn leaf() -> impl Strategy<Value = SearchQuery> {
    let fields = prop::sample::select(vec![
        vec![],
        vec!["title".to_owned()],
        vec!["body".to_owned()],
        vec!["title".to_owned(), "body".to_owned()],
        vec!["brand".to_owned()],
    ]);
    prop_oneof![
        Just(SearchQuery::All),
        (
            fields.clone(),
            text(),
            any::<bool>(),
            prop::option::of(1u8..3)
        )
            .prop_map(|(fields, text, all, fuzzy)| SearchQuery::Match {
                fields,
                text,
                all,
                fuzzy
            }),
        (fields.clone(), text(), 0u32..3).prop_map(|(fields, text, slop)| SearchQuery::Phrase {
            fields,
            text,
            slop
        }),
        (
            fields.clone(),
            prop::sample::select(&["sh", "run", "tra", "x"][..])
        )
            .prop_map(|(fields, t)| SearchQuery::Prefix {
                fields,
                text: t.to_owned()
            }),
        (fields, prop::sample::select(&["sho*", "r?d", "*er"][..])).prop_map(|(fields, p)| {
            SearchQuery::Wildcard {
                fields,
                pattern: p.to_owned(),
            }
        }),
        (0f64..100.0, 0f64..100.0).prop_map(|(a, b)| SearchQuery::Range {
            field: "price".into(),
            lo: Bound::Included(Lit::Num(a.min(b))),
            hi: Bound::Excluded(Lit::Num(a.max(b))),
        }),
        prop::sample::select(&["acme", "zeta", "Acme"][..]).prop_map(|b| SearchQuery::Equals {
            field: "brand".into(),
            value: Lit::Str(b.to_owned()),
        }),
        prop::sample::select(&["a", "b", "A"][..]).prop_map(|b| SearchQuery::Equals {
            field: "tags".into(),
            value: Lit::Str(b.to_owned()),
        }),
        Just(SearchQuery::Exists("tags".into())),
    ]
}

fn query() -> impl Strategy<Value = SearchQuery> {
    leaf().prop_recursive(3, 16, 4, |inner| {
        (
            prop::collection::vec(inner.clone(), 0..3),
            prop::collection::vec(inner.clone(), 0..3),
            prop::collection::vec(inner.clone(), 0..2),
            prop::collection::vec(inner, 0..2),
            0usize..2,
        )
            .prop_map(
                |(must, should, must_not, filter, min_should)| SearchQuery::Bool {
                    must,
                    should,
                    must_not,
                    filter,
                    min_should,
                },
            )
    })
}

fn in_index(f: &FieldDef) -> bool {
    f.name == "title" || f.name == "body"
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]
    #[test]
    fn candidates_hold_every_match(docs in docs(), q in query()) {
        let a = an();
        let d = def();
        let mut ix = MemIndex::default();
        for x in &docs {
            ix.add(&a, &[&x.title, &x.body]);
        }
        let c = compile(&q, &d, &a, &in_index).unwrap();
        let truth: HashSet<DocId> = docs
            .iter()
            .enumerate()
            .filter(|(_, x)| c.check(*x, &a))
            .map(|(i, _)| i as DocId)
            .collect();
        match c.candidates(&ix) {
            Some(cands) => {
                let cs: HashSet<DocId> = cands.iter().copied().collect();
                prop_assert!(truth.is_subset(&cs), "{q:?}: matches {truth:?} not in candidates {cs:?}");
                if c.exact() {
                    prop_assert_eq!(&truth, &cs, "{:?}", q);
                }
            }
            None => {
                if c.exact() {
                    prop_assert_eq!(truth.len(), docs.len(), "{:?}", q);
                }
            }
        }
    }
}

fn doc(title: &str, body: &str) -> Doc {
    Doc {
        title: title.into(),
        body: body.into(),
        brand: "acme".into(),
        price: 10,
        tags: "a, b".into(),
        key: Key::of_parts(&[crate::schema::KeyPart::Int(1)]),
    }
}

#[test]
fn field_scoped_words_need_a_check_and_get_one() {
    let a = an();
    let d = def();
    let q = SearchQuery::Match {
        fields: vec!["title".into()],
        text: "trail".into(),
        all: false,
        fuzzy: None,
    };
    let c = compile(&q, &d, &a, &in_index).unwrap();
    assert!(!c.exact(), "title is one of the index's two fields");
    assert!(c.check(&doc("trail shoe", ""), &a));
    assert!(!c.check(&doc("road shoe", "trail"), &a));
    // Both text fields: the index alone answers.
    let q = SearchQuery::Match {
        fields: vec![],
        text: "trail".into(),
        all: false,
        fuzzy: None,
    };
    assert!(compile(&q, &d, &a, &in_index).unwrap().exact());
}

#[test]
fn a_path_of_a_dynamic_index_needs_a_check() {
    let a = an();
    let mut d = def();
    d.dynamic = true;
    d.fields.clear();
    let q = SearchQuery::Match {
        fields: vec!["title".into()],
        text: "trail".into(),
        all: false,
        fuzzy: None,
    };
    let c = compile(&q, &d, &a, &|_: &FieldDef| true).unwrap();
    assert!(!c.exact(), "every string is in the index, not only title's");
    assert!(c.check(&doc("trail", ""), &a));
    assert!(!c.check(&doc("road", "trail"), &a));
}

#[test]
fn unindexed_words_are_left_out_as_innodb_leaves_them() {
    let a = an();
    let d = def();
    // "an" is too short, "the" a stop word: only "shoe" counts.
    let q = SearchQuery::Match {
        fields: vec![],
        text: "an the shoe".into(),
        all: true,
        fuzzy: None,
    };
    let c = compile(&q, &d, &a, &in_index).unwrap();
    assert!(c.check(&doc("a shoe", ""), &a));
    let Some(Node::Group(ops)) = c.rank_node() else {
        panic!("a rank node");
    };
    assert_eq!(ops.len(), 1);
}

#[test]
fn phrases_fuzzy_wildcards_and_dates() {
    let a = an();
    let d = def();
    let ph = |t: &str, slop| SearchQuery::Phrase {
        fields: vec![],
        text: t.into(),
        slop,
    };
    let c = compile(&ph("running shoe", 0), &d, &a, &in_index).unwrap();
    assert!(c.check(&doc("red running shoe", ""), &a));
    assert!(!c.check(&doc("shoe running", ""), &a));
    assert!(!c.check(&doc("running red shoe", ""), &a));
    let c = compile(&ph("running shoe", 1), &d, &a, &in_index).unwrap();
    assert!(c.check(&doc("running red shoe", ""), &a));
    // The column gap keeps a phrase inside one field.
    let c = compile(&ph("running shoe", 0), &d, &a, &in_index).unwrap();
    assert!(!c.check(&doc("running", "shoe"), &a));
    let fz = SearchQuery::Match {
        fields: vec![],
        text: "shoo".into(),
        all: false,
        fuzzy: Some(1),
    };
    let c = compile(&fz, &d, &a, &in_index).unwrap();
    assert!(c.check(&doc("shoe", ""), &a));
    assert!(!c.check(&doc("shoelace", ""), &a));
    let wc = SearchQuery::Wildcard {
        fields: vec![],
        pattern: "SHO*".into(),
    };
    assert!(
        compile(&wc, &d, &a, &in_index)
            .unwrap()
            .check(&doc("Shoelace", ""), &a)
    );
    assert_eq!(date_ms("1970-01-02"), Some(86_400_000));
    assert_eq!(date_ms("2024-03-01T10:00:00.5Z"), Some(1_709_287_200_500));
    assert_eq!(date_ms("2024-03-01 10:00:00"), Some(1_709_287_200_000));
    let re = SearchQuery::Regex {
        fields: vec![],
        pattern: "a.*".into(),
    };
    assert_eq!(
        compile(&re, &d, &a, &in_index).unwrap_err().code(),
        Some(SprigCode::SearchUnsupported)
    );
}

#[test]
fn keys_and_facets() {
    let a = an();
    let d = def();
    let k1 = Key::of_parts(&[crate::schema::KeyPart::Int(1)]);
    let q = SearchQuery::Bool {
        must: vec![SearchQuery::Match {
            fields: vec![],
            text: "shoe".into(),
            all: false,
            fuzzy: None,
        }],
        should: vec![],
        must_not: vec![],
        filter: vec![SearchQuery::Keys(vec![k1.clone()])],
        min_should: 0,
    };
    let c = compile(&q, &d, &a, &in_index).unwrap();
    assert!(c.exact());
    assert_eq!(c.keys().map(HashSet::len), Some(1));
    assert!(c.check(&doc("shoe", ""), &a));
    let brand = &d.fields[2];
    let rows = [
        vec![Val::Str("acme".into())],
        vec![Val::Str("zeta".into())],
        vec![Val::Str("acme".into())],
    ];
    let b = facet(brand, 5, None, rows.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(b[0].value, serde_json::json!("acme"));
    assert_eq!(b[0].count, 2);
    let price = &d.fields[3];
    let rows = [vec![Val::Int(5)], vec![Val::Int(15)], vec![Val::Int(25)]];
    let b = facet(
        price,
        5,
        Some(&[0.0, 10.0, 20.0]),
        rows.iter().map(Vec::as_slice),
    )
    .unwrap();
    assert_eq!(b.iter().map(|x| x.count).collect::<Vec<_>>(), vec![1, 1]);
    assert!(facet(price, 5, None, rows.iter().map(Vec::as_slice)).is_err());
}

#[test]
fn within_counts_only_the_allowed_documents() {
    let a = an();
    let mut ix = MemIndex::default();
    for t in ["apple pie", "apple apple", "zebra apple", "apple"] {
        ix.add(&a, &[t]);
    }
    let allow: HashSet<DocId> = [0, 3].into_iter().collect();
    let w = Within {
        inner: &ix,
        allow: &allow,
    };
    assert_eq!(w.num_docs(), 2);
    assert_eq!(w.docs("apple").len(), 2);
    let q = Node::Group(vec![(Op::Opt, word("apple", false))]);
    let r = innodb::rank(&q, &w);
    assert!(r.iter().all(|(d, _)| allow.contains(d)));
}
