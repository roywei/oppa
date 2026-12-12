# Changelog

## Unreleased

First public release.

- Codex can check selected Google accounts during owner heartbeats through
  `[heartbeat.google_reads]`. This is opt-in. Remove that table before
  downgrading to an earlier binary.

- New Codex instances default to `gpt-6.3-astra`. Existing models and local
  memory stay in place. Use `--model` to select another model during setup.
- Conversation and worker prompts send compact JSON. Fresh and resumed turns
  share one set of per-turn facts.
- The 1Password broker lists metadata only. Replace calls to `secrets.get`
  with password manager autofill or private capture inside a local script.
  The script command still supports a single field and one-time codes.

- A Reachy Mini robot is a channel: a room device you talk with in full duplex. A voice model (OpenAI
  Realtime, `gpt-realtime-2.1` by default) answers small talk and hands everything else to the assistant, so
  only the voice is billed by the provider. The robot sleeps until the assistant wakes it or has words for
  the room, or someone moves an antenna; asleep it holds no voice session and records nothing. It sleeps
  again when told to, by voice or by the assistant, and after a minute of quiet. The assistant steers it
  with `reachy.py ctl` (status, wake, sleep, look); a look returns one camera picture without a voice
  session. `resources/devices/reachy` has the app that runs on the robot and the set-up steps. Checked on
  2026-11-22 on a robot with synthetic speech in place of its microphone: woken by `ctl`, a request was
  handed to a real turn and its answer spoken 12 s later, a camera question answered, and sleep by voice,
  by `ctl` and by quiet; on the robot's own speaker, words from the assistant were spoken and it slept
  after the quiet. Spoken to through its own microphone
  the same day, it answered and slept on request, after one fix: its own waking sound was heard as a word
  and sent it back to sleep. The voice model can also turn the head and base, play a dance or a feeling and
  set the volume. Not yet done: those body tools have not been tried on the robot; a spoken message
  carries no `spoken` mark in the log (V-1); there is no wake word.
- A tapback can be any one emoji, not only the six classic ones: `messages.react` takes a tapback's name or
  an emoji, and iMessage sends an emoji as a custom tapback, confirmed like the others by reading it back on
  the message. This needs imsg 0.19 or later; an older one refuses an emoji as not sent. The manual now says
  friends react often and with the emoji that fits.
- The iMessage typing bubble shows in a group too while a turn answers someone there. It showed only in a
  direct chat, since a group turn may end silent; one that does clears the bubble.
- Voice on the web page records from the input chosen in the system's sound settings. Chrome, asked for
  no microphone in particular, took the built-in one while Bluetooth earbuds were the system's input.
- Voice on the web page says when the microphone is silent, as a Mac's built-in microphone is with the lid
  closed, where it used to send nothing or a message of dots. A recording with no words is not sent, and a
  hold that gets no answer within ten seconds says so. Found on the first real try, 2026-11-13.

- Voice on the web page, in two modes, off until the web channel's command names a key with `--voice-key`.
  Hold the microphone to say one message: what was heard is sent as typed, so the assistant gets the exact
  words. The live button keeps a full-duplex conversation open with a fast voice model (Boson Higgs Realtime)
  that answers small talk and hands everything else to the assistant. Replies are spoken in short form and
  shown in full. The page connects to the provider with a ten-minute key, so the provider's key stays on the
  Mac and audio does not pass through OPPA. `--host` lets a local HTTPS proxy such as `tailscale serve`
  present the page to a phone. Measured from this Mac on 2026-11-12 with synthetic speech: words heard in
  about 0.5 s, the hand-off in 0.6 s, first spoken audio in about 1 s. Not yet done: the microphone and
  playback code has been checked for syntax only and needs a first real try in a browser; a spoken message
  carries no `spoken` mark in the log (V-1); live small talk is not logged.
- The nightly review gets up to 15 minutes a turn, or an agent's `timeout_seconds` when that is longer. It
  ran under the deadline for a reply, and on an instance where that is two minutes its turns were ended as
  timeouts mid-read, two in a row on 2026-11-12, so a night's span was read again slot after slot or only in
  part. Every other turn keeps the agent's `timeout_seconds`. While a review runs, a message in the same
  chat waits for it to end. Not yet run on a real instance.
- A heartbeat or a wake that comes due while a message waits for its turn runs after that turn. A message
  waits `gather_seconds` for its author's follow-ups; a look handed over in that wait used to run first, read
  the message and answer it read-only. On 2026-11-11 an owner who asked about something on the computer two
  seconds before a heartbeat was told the turn could not look. The look is now left until serve's next tick,
  up to 30 seconds after the message's turn ends. A look about a newcomer that falls in the same wait is not
  held. Not yet run on a real instance.

- Slack replies are sent as Markdown that Slack renders: tables, code blocks with their language, lists and
  links, where a reply used to be rewritten into Slack's older markup and showed tables and code as plain text.
  A long reply still goes in parts of at most 3,900 characters, and a code block cut between two parts is now
  closed in the first and opened again in the next. @here, @channel, @everyone and a user-group mention in
  a reply no longer notify anyone; a mention of one person still works. The formatting lives in `adapters/slack_format.py`, a single file with no OPPA imports, so another
  tool that posts to Slack can copy it. One real message on 2026-11-12 confirmed the path: Slack took
  `markdown_text` from the app, with `&`, `<` and `>` unescaped, and stored it as a table block, a code block
  and a list.

- A background task chooses its own model and effort. `tasks.delegate` takes an optional `model` and `effort`
  beside the agent, which stays the choice of harness and provider; what a task leaves out is the agent's own
  from `config.toml`. The assistant is shown each registered agent's family, model and effort, and the manual
  has it fit the choice to the work and follow what the owner said in the rules note. A model the harness
  cannot run fails the task with its reason. Existing instances gain two columns on the tasks table in place; a build put back
  after an upgrade still runs, but cannot read the receipt of a task that chose a model or effort.

- Watches: the assistant can watch something all day without a model turn for every look. A schedule with
  `watch` (`every_minutes` 1 to 60, `until`, `cooldown_minutes` 5 to 1440, 30 by default) runs its command every
  few minutes from `at` until `until` on its days. Serve runs it on a task of its own, so no turn waits for it,
  one run at a time, and starts the schedule's turn only when the command prints a line `{"trigger": true}` or
  fails; after a turn none starts for the cooldown. An ask is owed a turn until one answers it: one made in the
  cooldown is held and reaches the next turn under `held` (five at most, the oldest dropped), one whose turn had
  not started when oppa stopped fires after the restart, and a run cut off mid-command reports that instead of
  staying silent. An ask counts as answered once its event is logged, as a schedule slot does. `runs/watch-<id>.json` keeps the latest run and the asks still owed, which
  `oppa schedules` shows as `last_run`. `oppa schedules add` takes `--every`, `--until` and `--cooldown`; at
  `computer` access `schedules.create` takes `watch` and `command`. The policy hash changes (the manual and the
  schedule tools), so sessions start afresh after an install. An earlier build cannot read a stored watch:
  cancel watches before installing one.
- The assistant has a soul and a face. Owners see two things: the Soul (`assistant/soul.md`: name, look,
  languages and personality, started from one of four presets in `resources/souls/`) and Memory. Every session
  reads three notes, soul first: the soul, the owner's own profile `people/<owner>/profile.md` (who they are and
  how they like things done) and `assistant/rules.md`. The owner profile used to be read from
  `people/<owner>/private/profile.md`, a path nothing wrote, so standing preferences drifted into the persona
  note. `household/profile.md` is no longer read, and `assistant/persona.md` stands in only for a soul not yet
  written, so an upgrade keeps the name and voice (the setup guide's "Upgrading to the soul note" moves it, and the
  assistant writes the soul from it at the owner's next change). The manual is now `resources/manual/MANUAL.md`
  and defers to the soul.
  Only the owner's own turn changes the soul or the rules. The face is a picture in `avatars/` beside the vault,
  which ignores itself in the private repository: `soul.avatar` (owner turns; below full access only a picture sent
  in the chat or an earlier face) and `oppa soul avatar <picture>` square it at 1024 pixels, one change at a time,
  and keep earlier faces.
  `messages.contact_card` sends the assistant's contact card in a direct chat, once per name and face: the
  iMessage adapter writes a vCard with the address Messages records for that chat and the face as its photo,
  with no bridge needed; other channels refuse it as not sent. The dashboard's tabs are Chat, Soul (face,
  presets, the soul note), Memory (about you, rules, people), Schedules, Access and Health. Setup asks for a
  name, a personality and a look, draws four faces with Codex on the owner's ChatGPT plan while it builds (an
  image key is the paid fallback, a picture or initials the free one), registers Codex beside a Claude driver,
  and asks about importing Claude Code and Codex memory up front. The import's closing message now says what it
  left out, and onboarding offers a paste-in prompt for other assistants.
- The OPPA mark no longer shows a sliver of blue between the hair and the right ear: the brand kit's new
  temple path is in `site/assets` (icon, face, lockups, social card) and in the dashboard's inline mark and favicon.
- iMessage tapbacks and the typing bubble, optional: both need imsg's bridge, which needs SIP off; without it
  text works as before and a tapback is refused as not sent. A turn reacts with `messages.react` (love, like, dislike,
  laugh, emphasize, question); a message takes one reaction, the first is final, and it is sent when the turn ends
  and counts as delivered only once Messages history shows it on the message. The bubble shows while a turn
  answering someone runs, without ever holding the turn up. The adapter's `--launch-bridge`
  (new installs) restarts Messages with the helper when it is down and SIP is off, at most once per boot.
  Setup has an optional "Tapbacks and typing" guide, also for later.
- The dashboard has one tab bar: the User/Developer switch is gone and Health is its last tab.
- Slack: `ask` posts as the assistant's own app, not as the owner. Agents in Slack skip every app post,
  including one made with the owner's token, so they find requests by checking the room on a schedule.
  Setup step 10 walks the owner through connecting each agent and pasting the polling prompt.

- First setup explicitly selects the coding agent performing it: Claude Code
  selects Claude, Codex selects Codex; repairs preserve the existing driver.
  The setup agent leaves choices and pending steps for OPPA to finish in chat.
  Codex setup checks CLI availability and ChatGPT subscription sign-in,
  and either driver verifies a second turn before
  service installation. API keys and Claude are not required for Codex setup.
  `oppa doctor` now detects missing or non-executable bundled harness CLIs;
  install the selected CLI on PATH, sign in, and retry an actual chat.
  Codex CLI 0.164.0 with ChatGPT sign-in passed disposable console turns at read
  and full access (same native session across each pair), a memory broker read,
  and web-chat init, login and reply through the page's HTTP API. The web drive
  now answers the browser and vault prompts too. Fresh-account browser sign-in,
  launchd credentials and phone delivery still require the owner's laptop test.
  Validation: `cargo test --offline`, `python3 scripts/audit.py` and
  `git diff --check` passed; the separate diff review found no policy changes.
- Documented switching an existing instance through the external coding agent,
  preserving OPPA memory and history and verifying the target subscription.
  This adds guidance, not an in-chat switch or a new settings command.
