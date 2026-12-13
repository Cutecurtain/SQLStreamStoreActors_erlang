%%%-------------------------------------------------------------------
%% @doc Worlds for the actor cases on SQLite, and through the wrapper.
%%
%% Both worlds use the SQLite store. The wrapper adds memory keys.
%% The common suite does not call this. It does not name a dialect.
%% @end
%%%-------------------------------------------------------------------

-module(actors_sqlite_world).

-export([plain/0, wrapped/0]).

plain() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_sqlite),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    Path = temp_path(),
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, <<>>),
    {ok, Pid} = sql_stream_store_sqlite_store:start(#{
        path => Path,
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
    Store = sql_stream_store:store(sql_stream_store_sqlite_store, Pid),
    Connect = fun() -> esqlite3:open(Path) end,
    {ok, Cursor} = sql_stream_store_actors_sqlite:start_link(#{connect => Connect}),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    #{
        store => Store,
        cursor => Cursor,
        pid => Pid,
        path => Path,
        stop => fun stop_plain/1
    }.

%% Same SQLite file as a plain world. Memory keys, not the in-memory
%% store. One `ensure_schema` for the wrapper. The actor code does not
%% call it. The cursor is the SQLite adapter on that file.
wrapped() ->
    Plain = plain(),
    {ok, _} = application:ensure_all_started(sql_stream_store_crypto),
    {ok, Keys} = sql_stream_store_crypto_keys_memory:start_link(),
    {ok, Wrapped} = sql_stream_store_crypto:start_link(maps:get(store, Plain), #{
        keys => Keys,
        dispose_inner => false
    }),
    ok = sql_stream_store_crypto:ensure_schema(Wrapped),
    Plain#{
        store => Wrapped,
        inner => maps:get(store, Plain),
        keys => Keys,
        stop => fun stop_wrapped/1
    }.

stop_plain(#{pid := Pid, path := Path}) ->
    _ = sql_stream_store_sqlite_store:dispose(Pid),
    _ = file:delete(Path),
    ok.

stop_wrapped(#{store := Store, pid := Pid, path := Path}) ->
    _ = sql_stream_store:dispose(Store),
    _ = sql_stream_store_sqlite_store:dispose(Pid),
    _ = file:delete(Path),
    ok.

temp_path() ->
    Dir = "/tmp/opencode",
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Name = io_lib:format("actors-~s-~s.sqlite", [
        integer_to_list(erlang:system_time(nanosecond)),
        integer_to_list(erlang:unique_integer([positive]))
    ]),
    filename:join(Dir, Name).
