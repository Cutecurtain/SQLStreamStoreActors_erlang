# sql_stream_store_actors

Actor processes and the cursor state machine. This application does not open a database and does not name a dialect.

A Postgres, MySQL, SQL Server, or SQLite package gives you the cursor adapter. This application does not. The in-memory cursor is `sql_stream_store_actors_cursor_memory`, in this application. There is no in-memory package and no HAL package.

## Depend

This comes in with whichever actors package you depend on. You do not usually list it yourself.

```erlang
{deps, [
    {sql_stream_store_actors, "1.3.0"}
]}.
```

That pulls `sql_stream_store_common` 1.1.0. It does not pull a driver, a store application, a crypto application, or a dialect package.

## Usage

The store and the cursor come from a dialect package. This application only sees the two handles. See the dialect README for `connect`. The event contract is [docs/events.md](../../docs/events.md). The cursor contract is [docs/cursor.md](../../docs/cursor.md). It does not change the cursor.

```erlang
{ok, Pid} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"counter-1">>,
    module => counter
}),
ok = sql_stream_store_actors:command(Pid, {add, 1}),
1 = sql_stream_store_actors:command(<<"counter-1">>, get).
```

`id` is a binary of at most 841 bytes. It is utf8. It does not start with `$` or `error:`. The error stream id is `<<"error:", Id/binary>>`, so that id is at most 847 characters. The column allows 1000. SQL Server indexes `IdOriginal` and `IdInternal`, and that key cannot exceed 1700 bytes. `NVARCHAR` is two bytes a character. Filling the column does not fit the index. The default registration is `global`, and the name is that same id. `none` and `{local, Name}` use the id as the stream id and do not register it globally.

`module` is your callback. The user module has `-behaviour(sql_stream_store_actors_gen_server)`, `-behaviour(sql_stream_store_actors_gen_statem)`, or `-behaviour(sql_stream_store_actors_supervisor)`. One of those three. Two, or none, is `start_failed`. It is not an edge. `kind/0` is gone.

`init/1` is optional for `sql_stream_store_actors_gen_server`. It is the seed. It is not written. It receives the args from `start_link` or from `open_child`. Missing `init/1` seeds the args. A restart calls `init/1` again, then notifies. It does not pass the old domain in. The init arguments are not the state. On a supervisor, `init/1` is the flags and the child list, not the domain seed. Missing supervisor `init/1` is `one_for_one`, intensity 1, period 5, and no static children. A shell's domain seed is the start args.

Decide returns facts. `handle_event({Type, Body}, State) -> State` applies them. `Type` is a binary the callback chose. `Body` is the decoded JSON term. This is the only writer of that handler's state. The library does not write type `<<"state">>`. A caller may choose that name. The library must not.

`handle_call(Request, From, State) -> {reply, Reply, [{Type, Body}]} | {stop, Reason, Reply, [{Type, Body}]}`. Optional. Missing is `{error, bad_command}`. The callback does not reply and does not return a new state. An empty list writes nothing. On `sql_stream_store_actors_gen_statem`, decide is the state function or `handle_event/4`. `handle_event/2` still applies the facts.

`code_change/3` is optional on the gen_server behaviour. `code_change/4` is optional on the gen_statem behaviour. It returns `{ok, [{Type, Body}]}` or `{error, Reason}`. An empty list writes nothing. A list is facts. They are appended, then `handle_event/2` applies them. The callback does not return the next state. Missing writes nothing. `{error, Reason}` writes nothing and fails the code change. The directory handler is not a user callback. It is not a callback on the supervisor behaviour. That stream is the library's directory. A code change there refreshes the process and writes nothing. A fact belongs on a child.

1.2.0 is a boot version. It has no `.appup`. A node on 1.1.0 or 1.0.0 cannot relup to it. Restart onto 1.2.0. Store and crypto 1.0.0 have no upgrade support. That arrived in their 1.1.0, and that version is itself a boot version with no `.appup`. A complex actors appup cannot relup those applications, so 1.1.1 cannot carry this dependency change.

1.2.1 must not be used. 1.2.1, 1.2.2, 1.2.3, and 1.2.4 were not published. The supported upgrade paths to 1.3.0 are 1.2.5 and 1.2.0. It does not restart the application. `sql_stream_store_actors.appup` uses `sql_stream_store_actors_appup:upgrade/0` on the way up and `downgrade/0` on the way down. The Extra is `{sql_stream_store_actors, upgrade}`. That refreshes the cached callbacks and does not call your `code_change`. Your `code_change` still runs for `sys:change_code` with your own Extra, and for an appup that updates your module, on a gen_server or a gen_statem. On a supervisor it does not. The shell is not the registered process. A child spec lists the shell and your module. A supervisor child also lists `sql_stream_store_actors_tree`. A hand-written spec whose start module is `sql_stream_store_actors` is still found, because the patch updates that module.

The shell implements `format_status/1` and legacy `format_status/2`. OTP calls the shell. If your module exports `format_status`, the shell calls it with your domain as `state`. If it does not, the default hides domain state and the last message. A supervisor with no shell keeps that state in `sql_stream_store_actors_tree`, and the tree hides it the same way.

`read_forwards/3` stays in 1.3.0 so a 1.2.5 or 1.2.0 runtime can still call it while io is loaded and runtime is not. Removing it in this version is an undef window. Drop it in the next minor.

`get` emits nothing. `{add, D}` emits `{<<"n">>, #{<<"n">> => N + D}}`. `handle_event/2` applies `{_, #{<<"n">> := N}}` to `N`.

```erlang
-module(counter).
-behaviour(sql_stream_store_actors_gen_server).
-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, 0}.

handle_event({_, #{<<"n">> := N}}, _State) ->
    N.

handle_call(get, _From, N) ->
    {reply, N, []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => N + D}}]}.
```

A supervisor uses `-behaviour(sql_stream_store_actors_supervisor)`. It does not export `kind/0`. `init/1` returns `{ok, {Flags, ChildSpecs}}`, the same shape as `supervisor`. Flags are `one_for_one`, `one_for_all`, or `rest_for_one`, plus intensity and period. Omitted keys are `one_for_one`, intensity 1, period 5. `simple_one_for_one` is rejected. It does not name a stream id. `open_child` and `close_child` stay API calls. Directory types stay `child_opened`, `child_closed`, `child_quarantined`, `child_released`. A pure supervisor implements neither `handle_call/3` nor `handle_event/2`.

A supervisor opens children. The child id is that child's stream id. The module and args are written on the parent stream as `child_opened`. The directory fold applies those facts. A restart of the parent reads that stream and starts the children that are still open. It does not remember them in the process. A child in the init list that is already open is not written again. `restart` on a child spec defaults to `transient`. The library sets shutdown and type.

```erlang
-module(root).
-behaviour(sql_stream_store_actors_supervisor).
-export([init/1]).

init(_Args) ->
    {ok, {#{strategy => one_for_one, intensity => 1, period => 5}, [
        {<<"counter-1">>, {counter, #{}}}
    ]}}.
```

```erlang
{ok, Sup} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"root">>,
    module => root
}),
ok = sql_stream_store_actors:command(<<"counter-1">>, {add, 1}),
ok = sql_stream_store_actors:open_child(Sup, <<"counter-2">>, counter, #{}),
ok = sql_stream_store_actors:close_child(Sup, <<"counter-1">>).
```

`close/1` appends `closed` on that actor's own stream. A later start of a closed id returns `{error, closed}` unless `reopen` is true. `close_stream/2` does the same write without a process. A shredded stream is already done. `close_stream/2` does not append to it.

`shred_tree/2` calls `sql_stream_store_crypto:crypto_shred/2`. Children first, then this stream. A failure leaves the parent readable. A second call is `ok`. It does not append `child_closed`. The next start of the parent does, if the parent key is still there. A start whose own key is gone returns `{error, shredded}` and does not fold. A process that is already running is not stopped. An append after shred creates a new key. The old events stay unreadable, and the next start fails as `decrypt_failed`, not `shredded`.

`register` and `lease_ms` have defaults. The lease is a minute. A challenger waits that long before `taken_over`. The owner does not append to stay alive. `renew_ms` is ignored.

Boot reads the stream in pages and applies each page before the next read. The page is not kept. The default page is 256 messages. Set `page_size` in the `sql_stream_store_actors` application environment to change the node default. The same key in the start map overrides it for that actor. A child started by the library uses the parent's page size. The value must be an integer from 1 through 10000. Anything else fails the start with `{error, {bad_page_size, page_size}}`. The error names the field and does not include the value.

The domain stream is still read from version 0. There is no snapshot. The pages only bound how many messages are held while that read runs. The directory read still starts at the cursor. Claim still uses the version read before the fold. An append during that fold makes the claim fail with `wrong_expected_version`, and the start stops. The next start reads again.

## HAL and HTTP

There is no HAL package. HAL and HTTP have no cursor table. The `hal` profile is not the default test profile. It puts the in-memory store behind HAL and runs the actor cases through the HTTP client. The cursor is the ETS table.

```
rebar3 as hal ct --suite actors_SUITE
```

That profile depends on `sql_stream_store_in_memory`, `sql_stream_store_hal`, and `sql_stream_store_http`. None of those is a package dependency. `script/ci` does not run this profile. The other libraries do not have a separate HAL profile either.

`release_after_poison_event_gone` is skipped. HTTP `read_stream_head_version` is a backwards read. After `delete_message` of the only message, that page's last version is -1, not the stream version the delete left behind.
