# Actor events

Plan. The change follows this file. The cursor contract is [cursor.md](cursor.md). If this file and that file disagree about the cursor, that file wins. Stop and report. Do not invent a cursor op, a column, a bind, a child table, or a second casing.

This file does not change `actor_supervisor_cursor`. One row per supervisor. No child column. No child op. No child foreign key. The in-memory cursor stays the ETS table in `sql_stream_store_actors`. Do not add `sql_stream_store_actors_in_memory`. Dialects do not change. Do not modify `../SQLStreamStore_erlang` or `../SQLEncryptedStreamStore_erlang`.

## Cursor, unchanged

The directory read is still the cursor-bounded forward read. The domain read is still a separate forward read from version 0. There is no domain snapshot. Replay applies one page and drops it. The page size bounds memory. It does not skip the domain read from 0. `state_read_from_zero_directory_from_cursor` is that split. A forced cursor past an open child still skips that child. A missing cursor row still reads the directory from 0. A lying cursor, first message version less than the stored version, still re-reads from 0.

The bound is still the oldest open or quarantined child's `open_version` and `open_position`, from `child_opened`. No open or quarantined child, and a tip at version `>= 0`, still stores `last version + 1` and the last position. Insert of a duplicate, or `{ok, 0}` from a missing `streams` row, is still ok. Those are not errors. `update_cursor` of a version that is not greater than the stored version still writes nothing.

`child_opened`, `child_closed`, `child_quarantined`, and `child_released` keep those type names. The cursor row is a stream version of `child_opened`. Renaming a directory type makes an existing row point at the wrong fact. Do not rename them. Do not add a directory type. Do not store the directory in the cursor table.

`claimed`, `taken_over`, and `closed` keep those type names. Recovery already keys off them. They are the fence, not domain state. The library no longer writes `renewed`. An old `renewed` is still dropped, and it still counts as a prior claim.

## What this removes

The library no longer writes type `state`. A caller may choose that name. The library must not. There is no domain event schema. `fold/2` is not a second interpretation of a state blob. `kind/0` is gone. A missing behaviour is `start_failed`. It is not an edge.

A command does not return the next domain. It returns facts. The message type is the name the callback chose. The body is the fact. State changes only when a handler applies an event. Replay is the same notify. An empty list writes nothing.

No compatibility read. A stream whose domain messages are type `state` folds only if a handler knows that type. The library does not special-case it.

## Process

An edge is one shell process, plus a linked `gen_event` manager started in `init`, before the claim append. A supervisor with `handle_call/3` is the same, and the shell stays beside the registered supervisor. A supervisor with no `handle_call/3` has no shell and no manager. That registered process is the supervisor. Its `init` claims, then folds the directory, before children start.

The shell, when there is one, owns the id, the store, the cursor, the expected version, registration, and, for a supervisor, the tree pid. It does not own domain state. It reads that back from the manager. An idle owner writes nothing. A supervisor with no shell owns those itself. The directory fold is the same function, cached. There is no second set of rules.

The manager is where state lives. The runtime adds handlers with `gen_event:add_sup_handler`. A `{gen_event_EXIT, _, Reason}` stops the shell. A handler that disappears while the shell stays up is a lie.

The user module is not a `gen_event` behaviour. A wrapper is. The wrapper drops what that handler must not see, decodes `json_data`, and calls `handle_event/2`. The user callback does not receive `#stream_message{}`. The wrapper keeps the message. A raise still builds the poison ref from it: id, version, message id, position, kind. The ref has no exception term and no event body. The poison event still goes on `<<"error:", Id/binary>>`. Recovery still does not read that stream.

Notify never runs before a successful append. A crash between append and notify is fine. The next start notifies the committed batch. If `handle_event/2` raises after a committed append, the shell stops. It does not reply success and keep the old handler state. The next start is the poison path.

`sql_stream_store_actors:start_link/1` reads the `behaviour` attribute, and `behavior` the same way. One of the three below. Two is `start_failed`. The public functions stay on `sql_stream_store_actors`. Callers do not name the shell.

One `start_supervised`. It picks the shell, links only after success, and waits for the continue. A supervisor with no `handle_call/3` returns the supervisor pid from that same function. Its claim and directory fold finish in `init`, before `sync`. A failed `init` does not exit the caller. Do not copy that path into each shell. The tree child spec starts through that function. `sql_stream_store_actors_tree` uses the flags from the user `init/1`. A missing `init/1` is `one_for_one`, intensity 1, period 5. `simple_one_for_one` is rejected. Quarantined children stay out of it.

`sql_stream_store_actors_server` stops being the process module. The boot, claim, append, poison, and tree calls move to a runtime the shells share. Do not leave the old `gen_server` startable.

## Behaviours

`init/1` is the seed for an edge. It is not written. A restart calls `init/1` again, then notifies. It does not pass the old domain in. Missing `init/1` seeds the handler with the args, as today. A supervisor `init/1` is the flags and the child list, not that seed.

`handle_event(Event, State) -> State`. `Event` is `{Type, Body}`. `Type` is a binary. `Body` is the decoded JSON term. This is the only writer of that handler's state.

Optional `handlers` in the start opts is a list of `Module | {Module, Args}`. Each is installed beside the behaviour module and replayed at boot. `fold/1` returns the behaviour module's handler state, not the extras. Do not add a second public getter.

A command that emits a reserved type returns `{error, reserved_type}` and writes nothing.

Reserved on every stream, applied by the shell, not delivered to any user handler: `claimed`, `taken_over`, `renewed`, `closed`. `renewed` stays reserved so an old row is not delivered and a command cannot emit it. The shell does not append it.

### `sql_stream_store_actors_gen_server`

The edge that used to be a `gen_server`. The shell implements `gen_server`. The user module does not. Those callbacks hand back the next state.

`handle_event/2` is required.

`handle_call(Request, From, State) -> {reply, Reply, [Event]} | {stop, Reason, Reply, [Event]}`. Optional. Missing is `{error, bad_command}`. The shell reads `State` from the handler, appends, notifies, then replies. `From` may be copied into a fact. The callback does not reply itself. It does not return a new state.

`handle_cast/2` and `handle_info/2` are optional. They return `{noreply, [Event]}`. A timeout in the shell return is process-local. It is not appended.

`terminate/2` is optional.

`command/2` is the call.

### `sql_stream_store_actors_gen_statem`

The edge that used to be a `gen_statem`. The shell implements `gen_statem`. The user module does not.

`callback_mode/0` is required. `state_functions` or `handle_event_function`.

`init/1` returns `{ok, StateName, Data}` or `{error, Reason}`. The seed is `{StateName, Data}`.

`handle_event/2` is required. It receives and returns `{StateName, Data}`. That is the only way the name changes. After notify, the shell reads the name back and that is the `gen_statem` state name. A decide return of `{next_state, Name, Data}` is not in this behaviour. A name that is not the result of an event cannot be replayed.

Decide, for `state_functions`, is `StateName(EventType, EventContent, Data)`. For `handle_event_function` it is `handle_event/4`. The arities differ. `/4` decides. `/2` evolves. Examples use `state_functions`.

A call returns `{keep_state, Reply, [Event]}`. A cast or info returns `{keep_state, [Event]}`. Either may add process actions after the events: timeout, postpone. Actions are not appended. A restart does not reconstruct them. A timeout that must survive a crash is an event the callback emits. Evolve does not arm it.

`command/2` is a call. `fold/1` returns `{StateName, Data}`.

`terminate/3` is optional.

### `sql_stream_store_actors_supervisor`

The exception. This behaviour has predetermined rules. The caller does not reimplement them. A user handler cannot replace them.

A supervisor with a shell installs its own supervised handler. That handler is the directory. It is not the user module. `directory/1` reads that handler. A supervisor with no shell has nowhere to put a handler. `directory/1` is the same fold, cached. `which_children/1` still reads the OTP tree. Do not conflate them.

`handle_event/2` on the user module is optional. Missing means user events do not change domain state. A present function that raises is `fold_failed`. The directory handler ignores user types. The user handler does not see directory types or lease types.

`init/1` returns `{ok, {Flags, ChildSpecs}}` or `ignore`. Same shape as `supervisor`. It is not written. Flags are strategy, intensity, and period. `one_for_all` and `rest_for_one` restart only children the directory opened. `simple_one_for_one` is `{error, {bad_flags, simple_one_for_one}}` and writes nothing. A child spec is `{Id, {Module, Args}}`, that plus `permanent | transient | temporary`, or `#{id => Id, start => {Module, Args}}`. `restart` defaults to `transient`. The library sets `shutdown` and `type`. Static children are opened after the claim. An already open child is not appended again. A closed static child is opened again. The directory fold is the apply function. The user does not reimplement it.

`handle_call/3`, `handle_cast/2`, `handle_info/2` are the gen_server shapes above. Optional. A supervisor with no `handle_call/3` has no shell. `actors_pure` implements neither `handle_call/3` nor `handle_event/2`. A supervisor that still has `handle_call/3` stays a gen_server shell beside the supervisor. The domain seed is the start args. `init/1` is not that seed. Do not invent a second process to put those callbacks on the supervisor pid.

`open_child/4` and `close_child/2` stay API calls. They append the directory events. They are not callbacks. On a supervisor stream those four types are reserved. A command cannot emit them. On an edge they are ordinary names if a caller emits them. An edge has no directory handler.

The directory handler applies only these rules. Anything else does not change the directory.

`child_opened` records `id_original`, `module`, `args`, `open_version`, `open_position`, and `open_message_id`. A second open of an already open child changes nothing. `args` defaults to `#{}` when the body omits it.

`child_closed` sets `closed`. An unknown id becomes `%{status => closed}`.

`child_quarantined` does not reopen a closed child. An unknown id becomes `%{status => quarantined}`. Otherwise the existing child becomes `quarantined`.

`child_released` moves `quarantined` to `open`. Any other status, including a missing id, changes nothing.

Start still opens children in `open_version` order. A child tail of `closed` or shredded still appends `child_closed` on the parent and does not start that child. A later child is `supervisor:start_child/2`. Its start function appends `child_opened`, then calls `start_supervised`. It does not call the supervisor back. `{error, bad_id}` and `{error, already_open}` come back from that function and write nothing. Quarantine release for a shell still runs in `handle_continue`, after the process is up. A supervisor with no shell releases at the end of `init`. A failed release does not exit `init` and does not restart the shell. `fold_failed` on the child still does not append a second poison from the parent. The child already wrote it.

`open_child` of a bad id is `{error, bad_id}` and writes nothing. An already open or quarantined child is `{error, already_open}`. An edge that is asked to open a child is `{error, not_a_supervisor}`.

## Boot, unchanged

Tail first, backwards, count 1, prefetch false. Then the forward reads. Then register. Then the claim append. A taken name stops without appending. `wrong_expected_version` unregisters and stops.

`shredded` stops before a forward read. A `closed` tail stops unless `reopen` is true. Recovery does not set `reopen`. An explicit open of a closed child still appends `claimed` on that child so the tail is no longer `closed`, then starts. The child's handlers still see the old events.

A challenger still waits `lease_ms` before `taken_over`. The default is a minute. The owner does not renew. A lost append on a command is still `lost`: stop the tree, unregister, stop. An idle owner does not notice until it writes.

`close/1` still appends `closed` on that actor's stream. An already closed tail appends nothing. `close_stream/2` is the same write without a process. A shredded stream appends nothing.

`shred_tree/2` still shreds children first, then the parent. It does not append `child_closed`. A later start of the parent does, if the parent key is still there.

## Tests

Assertions that the library wrote `state` change. The fact's type is the name the callback chose. `edge_stream_has_state_not_child_opened` still asserts the edge stream has no `child_opened`. `supervisor_stream_has_directory_not_child_state` still asserts the parent stream has `child_opened` and `child_closed`, and does not have the child's fact.

Injected messages of a non-reserved type still reach `handle_event/2`. A poison body can keep its type. The handler raises on the body. Do not special-case `state` to make that pass.

Cursor cases do not weaken. `close_does_not_move_cursor_restart_advances`, `quarantine_does_not_move_cursor_past_open`, `all_closed_cursor_moves_past_prefix`, `missing_row_reads_from_zero`, `state_read_from_zero_directory_from_cursor`, and `forced_cursor_past_open_skips_child` still describe the cursor. The domain type name in the split test may change. The two read positions may not.

Callback modules that export `kind/0` or `fold/2` move onto a behaviour: `actors_edge`, `actors_supervisor`, `actors_poison`, `actors_init_fail`, `actors_pure`, `identity_edge`, `identity_supervisor`, `identity_poison`, `chat_room`. Chat's say-fact is a caller-chosen type, not `state`. The history is the handler. Typing stays unwritten.

Do not edit a dialect suite unless it fails because a callback or a library-written type changed. Do not edit `priv/actor_supervisor_cursor.sql`. Do not edit `docs/cursor.md`.

## Docs, after the code

The READMEs stop saying each map is a `state` event. They point here and at the cursor contract. The callback section shows decide plus `handle_event/2`. This file stays the event contract. It does not absorb the cursor contract.

## Order

The runtime and the notify path land before a behaviour module is wired into `start_link`. The gen_server behaviour and the gen_statem behaviour do not edit the same files once dispatch exists. The supervisor handler is not parallel with the runtime extraction. It replaces `sql_stream_store_actors_fold:directory/1` as the applier. The fold module may keep the pure directory function if the handler calls it. Do not fork the rules.

Tests, the identity callbacks, and `examples/chat` wait until the behaviours exist. They do not share files with each other.
