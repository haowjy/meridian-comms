# Setting up the Slack app

`meridian-comms` talks to Slack as its own app, with a bot user named
`meridian-<owner>` (for Jimmy, `@meridian-jimmy`). The app connects over Socket Mode: the
daemon opens an outbound websocket, so nothing listens on a public port. The app has
no user token, so it can't read anyone's DMs, and it sees only the channels its bot is
invited to.

`meridian-comms setup` prints the manifest below with the owner's name filled in.

## 1. Create the app from the manifest

1. Open <https://api.slack.com/apps>, choose **Create New App**, then **From a
   manifest**, and pick the workspace.
2. Choose the JSON tab, replace its contents with the manifest, and create the app.

```json
{
  "display_information": {
    "name": "meridian-jimmy",
    "description": "Hands Slack messages to Jimmy's running agent sessions, and posts their answers."
  },
  "features": {
    "app_home": { "home_tab_enabled": true },
    "bot_user": { "display_name": "meridian-jimmy", "always_online": true },
    "slash_commands": [
      {
        "command": "/agent",
        "description": "Message one of Jimmy's agent sessions, or a project's inbox, in a new thread; or list the sessions",
        "usage_hint": "<session> <message> · <project> <message> · list · help",
        "should_escape": false
      }
    ]
  },
  "oauth_config": {
    "scopes": {
      "bot": [
        "channels:history",
        "channels:read",
        "groups:history",
        "groups:read",
        "chat:write",
        "commands",
        "reactions:write"
      ]
    }
  },
  "settings": {
    "event_subscriptions": {
      "bot_events": ["app_home_opened", "message.channels", "message.groups"]
    },
    "interactivity": { "is_enabled": true },
    "org_deploy_enabled": false,
    "socket_mode_enabled": true,
    "token_rotation_enabled": false
  }
}
```

What each scope is for:

| Scope | Used for |
|---|---|
| `channels:history`, `groups:history` | Message events, and reading a thread or a channel's recent messages (`read`, recovery) in public and private channels |
| `channels:read`, `groups:read` | Checking at startup whether a configured channel is shared with another organization |
| `chat:write` | Posting in threads the bot is in |
| `commands` | The `/agent` command, which starts a thread for one session or a project's inbox, or lists the sessions |
| `reactions:write` | The 👀 reaction on a message that woke someone |

Under Socket Mode the command has no request URL, and the form's session list needs no
options URL: both arrive over the same connection, with interactivity on.

**An existing app needs the usage hint set by hand.** Slack shows the hint beside
`/agent` as people type it, and keeps the old one until it is changed: under **Slash
Commands**, edit `/agent`, and set the usage hint and description to the ones in the
manifest above (or replace the manifest under **App Manifest**), and reinstall if Slack
asks.

The Home tab (`app_home`) is the bot's view of the owner's agents, and `app_home_opened`
tells the daemon someone opened it. Neither needs a scope; without the Home tab on, the
daemon can't publish the view (Slack answers `not_enabled`).

### An app made before `/agent` or the Home tab

The manifest above adds the `commands` scope, the `/agent` command, the Home tab and the
`app_home_opened` event. For an app that already exists:

1. Open the app at <https://api.slack.com/apps>, choose **App Manifest**, and replace it
   with what `meridian-comms setup` prints now. By hand instead: add the `commands` scope
   under **OAuth & Permissions**, create `/agent` under **Slash Commands**, switch on the
   **Home Tab** under **App Home**, and add `app_home_opened` under **Event
   Subscriptions**, **Subscribe to bot events**.
2. Slack asks to reinstall the app for the changes: under **Install App**, reinstall it
   once for all of them. The bot token normally stays the same; if Slack shows a new
   one, put it in `slack.env`.
3. Restart the daemon with a build that has the form and the Home tab.

## 2. Make the app-level token

Socket Mode needs a second token. Under **Basic Information**, **App-Level Tokens**,
choose **Generate Token and Scopes**, name it `socket`, add the scope
`connections:write`, and generate. It starts with `xapp-`.

## 3. Install the app and copy the bot token

Under **Install App**, install it to the workspace. Copy the **Bot User OAuth Token**;
it starts with `xoxb-`.

## 4. Put both tokens in `slack.env`

```sh
mkdir -p ~/.config/meridian-comms
install -m 600 /dev/null ~/.config/meridian-comms/slack.env
"${EDITOR:-nano}" ~/.config/meridian-comms/slack.env
```

with these two lines:

```sh
SLACK_BOT_TOKEN=xoxb-...
SLACK_APP_TOKEN=xapp-...
```

The daemon refuses to start if the file is readable by anyone but you. Don't paste the
tokens into a chat or an agent session.

## 5. Invite the bot to each channel

In each channel the config lists, run `/invite @meridian-jimmy`. The bot sees nothing in
a channel it isn't in.

## 6. Note the IDs the config needs

- **Channel IDs:** open the channel, click its name, and copy the ID at the bottom of
  the About tab (it starts with `C`).
- **People's member IDs:** open a profile, choose **⋮**, then **Copy member ID** (it
  starts with `U`). You need your own, your cofounder's, and Amp's bot user's.
