# Chat example

Plan. The change follows this file. The event contract is [events.md](events.md). The cursor contract is [cursor.md](cursor.md). If this file and either of those disagree, those files win. Stop and report. Do not invent a cursor op, a column, a bind, a child table, or a second casing. Do not edit `docs/cursor.md`, `docs/events.md`, `priv/actor_supervisor_cursor.sql`, or any dialect adapter. Do not modify `../SQLStreamStore_erlang` or `../SQLEncryptedStreamStore_erlang`.

This file does not change the library. It updates `examples/chat` so the example uses the supervisor behaviour. The hub stays the socket process. The room stays a `gen_server` callback. Typing stays unwritten.

## What this is not

Do not add a second room to the wire protocol. Do not make the hub an actor. Do not persist typing. Do not turn the room into a `gen_statem`. A name that is not the result of an event cannot be replayed, and typing must not survive a crash. Do not reimplement directory rules. Do not edit `chat_store.erl`. "The next start folds the same database" there is about the volume, not the actor.

## Shape

`<<"lobby">>` and `<<"smoke">>` are supervisor streams. The callback is `chat_lobby`. It uses `-behaviour(sql_stream_store_actors_supervisor)`. It implements neither `handle_call/3` nor `handle_event/2`. No `kind/0`. No `fold/2`.

The hub starts that supervisor, then `open_child` of one room. The child id is `<<Id/binary, "/room">>`. Confirm that id against the existing id rules before using it. A bad id is not a guess to paper over. The room module stays `chat_room`. The say-fact stays `<<"said">>`. The body stays `#{<<"from">> => From, <<"text">> => Text}`.

A later start of the supervisor opens that child from the directory. The hub must not `open_child` again if the child is already open. `already_open` writes nothing.

`crash` still kills the room actor, not the supervisor. The tree is `transient` and `one_for_one`, so an abnormal exit restarts the child. The hub waits for that name and reads history. It does not also `start_link` the room. That races the tree.

The parent stream has `child_opened`. It does not have `<<"said">>`. The child stream has `<<"said">>` and no `child_opened`.

The client protocol does not change. `welcome`, `said`, `typing`, `joined`, and `rebuilt` stay. The name on the wire stays the lobby name. The child stream id is not a protocol field.

## Order

You are the parent. You launch the subagents. A general subagent cannot launch more. Do not poll or sleep. Wait for the completion notice, then continue.

Use the subagent tool. `explore` is read-only. `general` may edit. For every general subagent pass model `xai/grok-4.7#high`. `explore` can stay on the session model.

Series, then parallel where the files allow it.

1. One `explore` subagent, thorough. Map `start_room`, `kill_room`, `restart`, and `crash` in `chat_hub`. Quote how the room pid is linked and what exit reason `crash` uses. List every "fold" string in `examples/chat`. List the smoke assertions that must still hold: the said line is in the history, the version is ahead of the message count, typing is absent from the rebuilt wire, a new hub on the same store reads the same line. Confirm the child id is legal. Do not edit.

2. After that returns, one general subagent. Add `examples/chat/src/chat_lobby.erl` only. Behaviour `sql_stream_store_actors_supervisor`. No `handle_call/3`, no `handle_event/2`, no `kind/0`. Do not edit the hub.

3. After that returns, one general subagent. Edit only `chat_hub.erl`. Start the lobby, open the one child, and on a later start use the child the supervisor already started. `crash` kills the room and waits for the tree. It does not start a second room process. Typing, sockets, and the wire protocol stay. Stop saying the hub folds the stream.

4. After that returns, three general subagents in parallel. They do not share files.
   - `chat.erl` and `chat_client.erl`. The shell text and the client reason stop saying "fold". The protocol does not change.
   - `chat_smoke.erl`. Keep the current script. Add the two stream assertions: parent has `child_opened` and not `<<"said">>`, child has `<<"said">>` and not `child_opened`. Do not weaken the typing check.
   - `examples/chat/README.md`. One supervisor stream, one room child, typing still unwritten. Point at `docs/events.md` and `docs/cursor.md`. Do not paste the cursor contract.

Then you verify. Do not delegate this. From `examples/chat` run `./smoke sqlite`. That needs no Docker. Do not compile from the repository root. Do not start Docker. Do not run `script/ci`. Fix failures in the example yourself. Do not edit a dialect suite. Report what passed, what you did not run, and any file you had to change outside this plan.
