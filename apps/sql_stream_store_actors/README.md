# sql_stream_store_actors

Actor processes, the fold, and the cursor state machine. This application does not open a database and does not name a dialect.

A Postgres, MySQL, SQL Server, or SQLite package gives you the cursor adapter. This application does not. The in-memory cursor is `sql_stream_store_actors_cursor_memory`, in this application. There is no in-memory package and no HAL package.

## Depend

This comes in with whichever actors package you depend on. You do not usually list it yourself.

```erlang
{deps, [
    {sql_stream_store_actors, "1.0.0"}
]}.
```

That pulls `sql_stream_store_common` 1.0.0. It does not pull a driver, a store application, a crypto application, or a dialect package.

## Usage

The store and the cursor come from a dialect package. This application only sees the two handles. See the dialect README for `connect`. The cursor contract is [docs/cursor.md](../../docs/cursor.md).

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

`module` is your callback. `kind/0` is optional. `supervisor` makes a directory. Anything else, including a missing `kind/0`, is an edge. `init/1` is optional. It receives the args from `start_link` or from `open_child`. It returns `{ok, Domain}` or `{error, Reason}`. Those args are not the state. Restart folds the stream and does not pass the old domain in.

`fold/2` receives one decoded `state` body and the domain so far. It returns the next domain. A raise is `fold_failed`. The poison event goes on `<<"error:", Id/binary>>`. It does not contain the event that failed. Directory events are not folded as state.

`handle_command/2` returns `{reply, Reply, Events}`. `Events` is a list of maps. Each map is one `state` event. An empty list writes nothing. `get` in the module below does not append. `{add, 1}` does.

```erlang
-module(counter).
-export([init/1, fold/2, handle_command/2]).

init(_Args) ->
    {ok, 0}.

fold(#{<<"n">> := N}, _Domain) ->
    N.

handle_command(get, N) ->
    {reply, N, []};
handle_command({add, D}, N) when is_integer(D) ->
    {reply, ok, [#{<<"n">> => N + D}]}.
```

A supervisor opens children. The child id is that child's stream id. The module and args are written on the parent stream. A restart of the parent reads that stream and starts the children that are still open. It does not remember them in the process.

```erlang
-module(root).
-export([kind/0]).

kind() ->
    supervisor.
```

```erlang
{ok, Sup} = sql_stream_store_actors:start_link(#{
    store => Store,
    cursor => Cursor,
    id => <<"root">>,
    module => root
}),
ok = sql_stream_store_actors:open_child(Sup, <<"counter-1">>, counter, #{}),
ok = sql_stream_store_actors:command(<<"counter-1">>, {add, 1}),
ok = sql_stream_store_actors:close_child(Sup, <<"counter-1">>).
```

`close/1` appends `closed` on that actor's own stream. A later start of a closed id returns `{error, closed}` unless `reopen` is true. `close_stream/2` does the same write without a process. A shredded stream is already done. `close_stream/2` does not append to it.

`shred_tree/2` calls `sql_stream_store_crypto:crypto_shred/2`. Children first, then this stream. A failure leaves the parent readable. A second call is `ok`. It does not append `child_closed`. The next start of the parent does, if the parent key is still there. A start whose own key is gone returns `{error, shredded}` and does not fold. A process that is already running is not stopped. An append after shred creates a new key. The old events stay unreadable, and the next start fails as `decrypt_failed`, not `shredded`.

`register`, `lease_ms`, and `renew_ms` have defaults. The lease is a minute. Renew is half of that. Change them when there is a measurement.

## HAL and HTTP

There is no HAL package. HAL and HTTP have no cursor table. The `hal` profile is not the default test profile. It puts the in-memory store behind HAL and runs the actor cases through the HTTP client. The cursor is the ETS table.

```
rebar3 as hal ct --suite actors_SUITE
```

That profile depends on `sql_stream_store_in_memory`, `sql_stream_store_hal`, and `sql_stream_store_http`. None of those is a package dependency. `script/ci` does not run this profile. The other libraries do not have a separate HAL profile either.

`release_after_poison_event_gone` is skipped. HTTP `read_stream_head_version` is a backwards read. After `delete_message` of the only message, that page's last version is -1, not the stream version the delete left behind.
