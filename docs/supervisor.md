# Supervisor process

Plan. The change follows this file. The event contract is [events.md](events.md). The cursor contract is [cursor.md](cursor.md). If this file and either of those disagree about a directory type name, a reserved type, the fold rules, a claim, `closed`, or the cursor, those files win. Stop and report. Do not invent a cursor op, a column, a bind, a child table, or a second casing. Do not edit `docs/cursor.md`, `priv/actor_supervisor_cursor.sql`, or any dialect adapter. Do not modify `../SQLStreamStore_erlang` or `../SQLEncryptedStreamStore_erlang`.

This file replaces the process shape of `sql_stream_store_actors_supervisor`. It does not replace the directory. Update a sentence in `docs/events.md` only when the step that makes that sentence false has landed. Do not update it ahead of the code.

## Target

The stream id is a supervisor pid. `supervisor:which_children/1`, `supervisor:count_children/1`, and `supervisor:start_child/2` work on it. The user module's supervisor callback is `init/1`. It returns `{ok, {Flags, ChildSpecs}}`, the same shape as `supervisor`. Flags are `one_for_one`, `one_for_all`, or `rest_for_one`, plus intensity and period. Omitted map keys are `one_for_one`, intensity 1, period 5. `simple_one_for_one` is rejected. It does not name a stream id. The child list is opened after the claim, as `child_opened` facts. The directory fold applies them. A child the directory already has open is started and not appended again. A static child whose directory status is `closed` is opened again. A later child is `supervisor:start_child/2`. Its start function appends `child_opened`, then calls `start_supervised`. It does not call the supervisor back. That would deadlock. The gen_server shell goes away for a supervisor with no domain. A shell's domain seed is the start args. `init/1` is not that seed.

The tree is already a normal supervisor. The process you call is a gen_server because an OTP supervisor has no callback for the directory. That is the thing this file removes, in the order below. Do not start at step 2.

## Rules that do not bend

- The directory types stay `child_opened`, `child_closed`, `child_quarantined`, and `child_released`. No new type. No rename.
- Those four stay reserved on a supervisor stream. A command cannot emit them.
- The fold rules stay in one function. A handler may call it. Do not fork them.
- `directory/1` is not `which_children/1`. One is the stream. The other is the live tree. Quarantined children are in the first and not in the second.
- The cursor is untouched. No child column. No child op. No second casing.
- A child id is still a stream id: a binary, at most 841 bytes, UTF-8, not starting with `$` or `error:`. A bad id is `{error, bad_id}` and writes nothing.
- `one_for_one`, `one_for_all`, and `rest_for_one`. The OTP tree holds only children the directory opened, so those strategies restart that set. The restart start function does not append `child_opened`. `simple_one_for_one` does not fit a named stream id. It is `{error, {bad_flags, simple_one_for_one}}` and writes nothing.
- An abnormal exit still restarts that one child. `temporary` would not. `permanent` would restart a child whose tail is `closed`.
- A failed child `init` still does not kill the supervisor. Children still start through `start_supervised`.
- `closed` stays. A start still appends one `claimed` or `taken_over`. An explicit reopen still appends one non-`closed` fact so the tail is no longer `closed`. The owner still does not append to stay alive.

## Compromises

**No user callback for `start_child`.** The append cannot live in the supervisor loop. The child's start function appends, using the store, while `start_child` holds the supervisor. One start at a time, so the expected version does not race. `{error, already_open}` and `{error, bad_id}` come back from that start function and write nothing. A raw `start_child` with an arbitrary MFA would bypass the directory. The only accepted spec is an actor spec, `{Id, {Module, Args}}`. Anything else is `{error, bad_child_spec}` and writes nothing.

**No mailbox.** `handle_call`, `handle_cast`, and `handle_info` cannot exist on a supervisor process. Drop them from this behaviour. `actors_pure` and `chat_lobby` already implement neither. A command belongs on an edge. A supervisor that still has domain facts stays a gen_server until that domain moves to a child. Do not invent a second process to keep those callbacks on the supervisor pid.

**`close_child` is not `terminate_child`.** `terminate_child` leaves the spec, so a later `restart_child` would start a child the directory has closed. Close is `terminate_child`, then `delete_child`, then `child_closed`. A raw `terminate_child` does not write the fact. The wrapper is the supported close. The window between delete and append is accepted.

**Quarantine is not a restart type.** The supervisor restarts a `transient` child before any other process can delete it. A quarantine is an orderly shutdown, reason `shutdown`, which `transient` does not restart. Then delete the spec and append `child_quarantined`. A raw `exit(Pid, kill)` still restarts. That stays the crash path. Quarantine is not a kill.

**`directory/1` reads a gen_event handler today.** A supervisor process has nowhere to put that handler. `directory/1` folds the stream with the same function. A cache is allowed. A second set of rules is not. `which_children/1` remains the OTP call.

**The child spec is `worker`, shutdown 5000, unless the child behaviour is a supervisor.** Then `type` is `supervisor` and `shutdown` is `infinity`. Other children stay `transient` workers, shutdown 5000. `modules` is the shell and the user module. A supervisor child also lists `sql_stream_store_actors_tree`. That is what a patch upgrade needs. The shell stays in the list. The side shell is not a child. The application supervisor's upgrade process lists it, so a purge of the shell module suspends it first.

**Registration.** Keep `{global, Id}` with the stream id. Do not make the name an atom. Callers use the pid or `{via, global, Id}`.

**`init` failure.** `supervisor:start_link` already returns `{error, Reason}` and does not kill the caller. Do not add a special wrapper on the supervisor itself. Children still use `start_supervised`.

## Order

1. Let the registered process be the supervisor, with the shell still beside it, and accept only actor child specs. Prove `which_children` and `start_child` against the existing suite. Do not delete the gen_server shell in this step. Do not change quarantine. Do not change `type` or `shutdown`. Do not edit `docs/events.md` in this step unless a sentence is already false.

2. Move the claim, the directory fold, and the child append into `init` and the start function. Delete the gen_server shell for a supervisor that has no `handle_call/3`. Then update the process-shape sentences in `docs/events.md`.

3. Only then change quarantine to a shutdown-and-delete, and set `type` and `shutdown` from the child behaviour.

Do not start at step 2. Step 1 is the part that can fail without touching the cursor or the directory types.
