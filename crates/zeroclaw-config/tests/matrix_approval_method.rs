use zeroclaw_config::schema::{Config, MatrixApprovalMethod, MatrixConfig};

const METHODS: [(&str, MatrixApprovalMethod); 3] = [
    ("typed_only", MatrixApprovalMethod::TypedOnly),
    ("reaction", MatrixApprovalMethod::Reaction),
    ("poll", MatrixApprovalMethod::Poll),
];

/// Parses a config whose `[channels.matrix.main]` table also holds `line`.
fn parse(line: &str) -> Result<Config, toml::de::Error> {
    toml::from_str(&format!(
        "[channels.matrix.main]\nhomeserver = \"https://matrix.example.org\"\n{line}\n"
    ))
}

fn method(config: &Config) -> MatrixApprovalMethod {
    config.channels.matrix["main"].approval_method
}

#[test]
fn a_missing_key_gives_reaction() {
    let config = parse("").expect("config parses");
    assert_eq!(method(&config), MatrixApprovalMethod::Reaction);
    assert_eq!(
        MatrixConfig::default().approval_method,
        MatrixApprovalMethod::Reaction
    );
}

#[test]
fn each_method_loads_from_toml_and_survives_a_round_trip() {
    METHODS.into_iter().for_each(|(name, expected)| {
        let config = parse(&format!("approval_method = \"{name}\"")).expect(name);
        assert_eq!(method(&config), expected);

        let matrix = toml::to_string(&config.channels.matrix["main"]).expect("serializes");
        assert!(
            matrix.contains(&format!("approval_method = \"{name}\"")),
            "{matrix}"
        );
        let reloaded: MatrixConfig = toml::from_str(&matrix).expect("parses again");
        assert_eq!(reloaded.approval_method, expected);
    });
}

#[test]
fn any_other_value_is_rejected() {
    ["Poll", "Reaction", "typed-only", "typedonly", ""]
        .into_iter()
        .for_each(|name| {
            let error = parse(&format!("approval_method = \"{name}\"")).expect_err(name);
            assert!(error.to_string().contains("unknown variant"), "{error}");
        });
}

#[test]
fn set_prop_accepts_each_method_and_rejects_any_other_value() {
    let path = "channels.matrix.main.approval_method";
    let mut config = parse("").expect("config parses");
    METHODS.into_iter().for_each(|(name, expected)| {
        config.set_prop(path, name).expect(name);
        assert_eq!(method(&config), expected);
        assert_eq!(config.get_prop(path).expect("readable"), name);
    });
    config
        .set_prop(path, "polls")
        .expect_err("polls is not a method");
    assert_eq!(method(&config), MatrixApprovalMethod::Poll);
}
