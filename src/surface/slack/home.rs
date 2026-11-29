//! The view of the agents, in two places with the same blocks: the Home tab,
//! published per person with `views.publish`, and the popup `/agent` opens, a
//! modal shown again with `views.update`. Their events are Slack's
//! `app_home_opened` for the Home tab (the Messages tab sends the same event,
//! and is not the view) and the clicks on their buttons, which carry no
//! channel or message: the popup carries its channel in `private_metadata`.
//! Refresh is an event; Message must open the form within Slack's 3 s, so it
//! goes the form's way, pushed over the popup.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::form::{Kind, person};
use super::{MAX_LABEL, SECTION_TEXT, Slack, plain};
use crate::model::{Agents, FormFor, Interaction, SurfaceEvent, View, ViewAt};

const REFRESH: &str = "home-refresh";
const MESSAGE: &str = "home-message";
const POPUP: &str = "agent-popup";
/// Slack's limits: blocks in a view, a header's text, a context's text, a button's value.
const MAX_BLOCKS: usize = 100;
const HEADER_TEXT: usize = 150;
const CONTEXT_TEXT: usize = 2000;
const MAX_BUTTON_VALUE: usize = 2000;

/// What the popup carries to its clicks.
#[derive(Serialize, Deserialize)]
struct Meta {
    /// The channel it was opened in, where Message opens the thread.
    #[serde(rename = "c")]
    conversation: String,
}

/// An `events_api` event that opened the Home tab.
pub(super) fn opened(event: &Value) -> Option<SurfaceEvent> {
    (event["type"] == "app_home_opened" && event["tab"] == "home").then_some(())?;
    Some(SurfaceEvent::ViewOpened(person(event["user"].as_str()?), ViewAt::Home))
}

/// The first action of a click on the Home tab or the popup, who clicked,
/// and where.
fn click(p: &Value) -> Option<(&Value, &str, ViewAt)> {
    let view = &p["view"];
    if p["type"] != "block_actions" {
        return None;
    }
    let at = match view["type"].as_str()? {
        "home" => ViewAt::Home,
        "modal" if view["callback_id"] == POPUP => {
            let meta: Meta = serde_json::from_str(view["private_metadata"].as_str()?).ok()?;
            ViewAt::Popup {
                id: view["id"].as_str()?.to_string(),
                conversation: meta.conversation,
            }
        }
        _ => return None,
    };
    Some((p["actions"].get(0)?, p["user"]["id"].as_str()?, at))
}

/// An `interactive` payload that is the Refresh button.
pub(super) fn refresh(p: &Value) -> Option<SurfaceEvent> {
    let (action, user, at) = click(p)?;
    (action["action_id"] == REFRESH).then(|| SurfaceEvent::ViewRefresh(person(user), at))
}

/// An envelope that is a Message button: the form, opened with its trigger.
pub(super) fn message(envelope: &Value) -> Option<(Kind, Interaction)> {
    if envelope["type"] != "interactive" {
        return None;
    }
    let p = &envelope["payload"];
    let (action, user, at) = click(p)?;
    if action["action_id"] != MESSAGE {
        return None;
    }
    let to: FormFor = serde_json::from_str(action["value"].as_str()?).ok()?;
    Some((
        Kind::Click {
            trigger: p["trigger_id"].as_str()?.to_string(),
            push: matches!(at, ViewAt::Popup { .. }),
        },
        Interaction::ViewMessage { sender: person(user), to },
    ))
}

fn text(s: &str) -> Value {
    json!({"type": "section", "text": plain(s, SECTION_TEXT)})
}

fn context(s: &str) -> Value {
    json!({"type": "context", "elements": [plain(s, CONTEXT_TEXT)]})
}

fn button(label: &str, action: &str, value: Option<String>) -> Value {
    let mut b = json!({"type": "button", "action_id": action, "text": plain(label, MAX_LABEL)});
    if let Some(v) = value {
        b["value"] = json!(v);
    }
    b
}

/// The view as blocks, at most Slack's 100: what doesn't fit is cut at the
/// end and counted as groups not shown. Every text is `plain_text`, so nothing
/// from a source becomes a mention, a link or formatting.
pub(super) fn blocks(view: &View) -> Vec<Value> {
    let a: &Agents = match view {
        View::Note(t) => return vec![text(t)],
        View::Agents(a) => a,
    };
    let mut out = vec![
        json!({"type": "section", "text": plain(&a.title, SECTION_TEXT),
               "accessory": button("Refresh", REFRESH, None)}),
        context(&a.status),
    ];
    if a.projects.is_empty() {
        out.push(text(&a.empty));
        return out;
    }
    // Each group's blocks, its project's header with the first of them.
    let mut groups: Vec<Vec<Value>> = vec![];
    for p in &a.projects {
        for (i, g) in p.groups.iter().enumerate() {
            let mut blocks = vec![];
            if i == 0 {
                blocks.push(json!({"type": "header", "text": plain(&p.label, HEADER_TEXT)}));
            }
            blocks.push(text(&format!("▸ {}", g.label)));
            for agent in &g.agents {
                let mut b = text(&agent.line);
                let value = agent.message.as_ref().map(|m| serde_json::to_string(m).expect("plain strings"));
                if let Some(v) = value.filter(|v| v.len() <= MAX_BUTTON_VALUE) {
                    b["accessory"] = button("Message", MESSAGE, Some(v));
                }
                blocks.push(b);
            }
            if let Some(o) = &g.others {
                blocks.push(context(o));
            }
            groups.push(blocks);
        }
    }
    let total: usize = groups.iter().map(Vec::len).sum();
    if out.len() + total <= MAX_BLOCKS {
        out.extend(groups.into_iter().flatten());
        return out;
    }
    // One block is kept for the line that says what was cut.
    let room = MAX_BLOCKS - out.len() - 1;
    let mut shown = 0;
    let mut whole = 0;
    for g in &groups {
        let fits = g.len().min(room - shown);
        out.extend(g[..fits].iter().cloned());
        shown += fits;
        if fits < g.len() {
            break;
        }
        whole += 1;
    }
    let cut = groups.len() - whole;
    out.push(context(&format!(
        "{cut} more group{} not shown in full: Slack shows at most {MAX_BLOCKS} blocks.",
        if cut == 1 { "" } else { "s" }
    )));
    out
}

/// The popup opened in `conversation`, showing `view`.
pub(super) fn popup(conversation: &str, view: &View) -> Value {
    let meta = Meta {
        conversation: conversation.to_string(),
    };
    json!({
        "type": "modal", "callback_id": POPUP,
        "private_metadata": serde_json::to_string(&meta).expect("plain strings"),
        "title": plain("Agents", 24), "close": plain("Close", 24),
        "blocks": blocks(view),
    })
}

pub(super) async fn show(slack: &Slack, viewer: &str, at: &ViewAt, view: &View) -> Result<()> {
    let (method, body) = match at {
        ViewAt::Home => (
            "views.publish",
            json!({"user_id": viewer, "view": {"type": "home", "blocks": blocks(view)}}),
        ),
        ViewAt::Popup { id, conversation } => ("views.update", json!({"view_id": id, "view": popup(conversation, view)})),
    };
    slack.web.json(method, &body).await?;
    Ok(())
}

/// A modal that says `t`, for a click that has no channel to answer in.
pub(super) fn notice(t: &str) -> Value {
    json!({
        "type": "modal", "title": plain("meridian-comms", 24), "close": plain("OK", 24),
        "blocks": [text(t)],
    })
}
