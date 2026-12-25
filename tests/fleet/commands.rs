use crate::{
    operator::{Result, invoke},
    tree::{Command, Tree},
};
use serde_json::json;

pub fn configure(tree: &mut Tree) -> Result<()> {
    tree.aliases("tenant",&["ws"])?;
    tree.renderers.insert("app.Invitation".into(),|_|Ok("an invitation".into()));
    tree.mount("inventory", "app")?;
    tree.mount("catalog", "shared")?;
    tree.alias("inventory/view", "cell/get")?;
    tree.hide("inventory/view")?;
    tree.add(
        "spotlight",
        Command::Custom(|client, config, _| {
            Box::pin(async move {
                let rows =
                    invoke(client, config, "shared.Thing", "List", json!({"size":1})).await?;
                println!("{}", rows[0]["items"].as_array().map(Vec::len).unwrap_or(0));
                Ok(())
            })
        }),
    )?;
    tree.replace(
        "inventory/cell/get",
        Command::Custom(|_, _, _| {
            Box::pin(async {
                println!("replaced");
                Ok(())
            })
        }),
    )?;
    tree.formats.insert("label".into(), |v| {
        Ok(format!("label={}", v["alias"].as_str().unwrap_or("")))
    });
    tree.columns.insert(
        "app.Cell".into(),
        vec![("NAME", "/alias"), ("RESOURCE", "/id")],
    );
    // The formats and the default `tests/operator_output.rs` builds this tree with.
    let set = |name| std::env::var(name).ok();
    for name in set("FLEET_TEST_FORMATS").iter().flat_map(|v| v.split(',')) {
        tree.formats.insert(name.into(), |_| Ok("mine".into()));
    }
    if let Some(v) = set("FLEET_TEST_DEFAULT") {
        tree.default = v;
    }
    Ok(())
}
