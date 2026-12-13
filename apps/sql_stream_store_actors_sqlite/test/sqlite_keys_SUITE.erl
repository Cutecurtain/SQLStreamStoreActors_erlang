%%%-------------------------------------------------------------------
%% @doc Wrapper cases through the SQLite key adapter. One real key table.
%% @end
%%%-------------------------------------------------------------------

-module(sqlite_keys_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    first_append_one_key/1,
    racing_appends_one_key/1,
    prefix_ids_are_two_keys/1,
    poison_error_key_is_distinct/1
]).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [
        first_append_one_key,
        racing_appends_one_key,
        prefix_ids_are_two_keys,
        poison_error_key_is_distinct
    ].

init_per_testcase(_Case, Config) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_sqlite),
    {ok, _} = application:ensure_all_started(sql_stream_store_crypto),
    {ok, _} = application:ensure_all_started(sql_stream_store_crypto_sqlite),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    Path = filename:join("/tmp/opencode", io_lib:format("keys-~s-~s.sqlite", [
        integer_to_list(erlang:system_time(nanosecond)),
        integer_to_list(erlang:unique_integer([positive]))
    ])),
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, <<>>),
    {ok, Pid} = sql_stream_store_sqlite_store:start(#{
        path => Path,
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
    Inner = sql_stream_store:store(sql_stream_store_sqlite_store, Pid),
    {ok, Keys} = sql_stream_store_crypto_sqlite:start_link(#{file => Path}),
    {ok, Store} = sql_stream_store_crypto:start_link(Inner, #{keys => Keys}),
    ok = sql_stream_store_crypto:ensure_schema(Store),
    {ok, Cursor} = sql_stream_store_actors_cursor_memory:start_link(),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    [{path, Path}, {pid, Pid}, {keys, Keys}, {store, Store}, {cursor, Cursor} | Config].

end_per_testcase(_Case, Config) ->
    _ = sql_stream_store:dispose(?config(store, Config)),
    _ = sql_stream_store_sqlite_store:dispose(?config(pid, Config)),
    _ = file:delete(?config(path, Config)),
    ok.

first_append_one_key(Config) ->
    World = world(Config),
    {ok, Pid} = actors_ct:start(World, <<"sql-root">>, actors_edge),
    ok = sql_stream_store_actors:command(Pid, {add, 1}),
    Key = key(Config, <<"sql-root">>),
    32 = byte_size(maps:get(key_material, Key)),
    <<"AES-256-GCM">> = maps:get(algorithm, Key),
    false = maps:get(wrapped, Key),
    1 = count_keys(Config).

racing_appends_one_key(Config) ->
    Store = ?config(store, Config),
    Id = <<"race-root">>,
    Parent = self(),
    Spawn = fun(Tag) ->
        spawn(fun() ->
            Result = sql_stream_store:append_to_stream(Store, Id, ?EXPECTED_VERSION_NO_STREAM, [
                message(Tag)
            ]),
            Parent ! {done, Tag, Result}
        end)
    end,
    Spawn(1),
    Spawn(2),
    ok = wait_done(2),
    1 = count_keys(Config),
    {ok, #{key_material := Key}} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), Id),
    32 = byte_size(Key).

prefix_ids_are_two_keys(Config) ->
    Store = ?config(store, Config),
    ok = append(Store, <<"pre">>),
    ok = append(Store, <<"prefix">>),
    {ok, #{key_material := A}} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"pre">>),
    {ok, #{key_material := B}} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"prefix">>),
    true = A =/= B,
    2 = count_ids(Config, [<<"pre">>, <<"prefix">>]).

poison_error_key_is_distinct(Config) ->
    World = world(Config),
    Store = ?config(store, Config),
    {ok, _} = sql_stream_store_actors_io:append_any(Store, <<"bad-sql">>, <<"state">>, #{<<"poison">> => true}),
    {ok, Sup} = actors_ct:start(World, <<"sql-q">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"bad-sql">>, actors_poison, #{}),
    {ok, #{key_material := ActorKey}} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"bad-sql">>),
    {ok, #{key_material := ErrorKey}} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"error:bad-sql">>),
    true = ActorKey =/= ErrorKey,
    [Error] = actors_ct:messages(Store, <<"error:bad-sql">>),
    Body = actors_ct:body(Error),
    <<"fold_failed">> = maps:get(<<"kind">>, Body),
    false = maps:is_key(<<"json_data">>, Body).

world(Config) ->
    #{
        store => ?config(store, Config),
        cursor => ?config(cursor, Config),
        pid => ?config(pid, Config)
    }.

key(Config, Id) ->
    {ok, Key} = sql_stream_store_crypto_keys:read_key(?config(keys, Config), Id),
    Key.

count_keys(Config) ->
    {ok, Conn} = esqlite3:open(?config(path, Config)),
    try
        [[N]] = esqlite3:q(Conn, <<"SELECT COUNT(*) FROM stream_encryption_keys">>),
        N
    after
        _ = esqlite3:close(Conn)
    end.

count_ids(Config, Ids) ->
    length([Id || Id <- Ids, key_exists(Config, Id)]).

key_exists(Config, Id) ->
    case sql_stream_store_crypto_keys:read_key(?config(keys, Config), Id) of
        {ok, #{}} ->
            true;
        shredded ->
            false
    end.

append(Store, Id) ->
    {ok, _} = sql_stream_store:append_to_stream(Store, Id, ?EXPECTED_VERSION_NO_STREAM, [message(Id)]),
    ok.

message(Tag) ->
    #new_stream_message{
        message_id = sql_stream_store_actors_io:message_id(),
        type = <<"state">>,
        json_data = sql_stream_store_actors_io:encode(#{<<"n">> => Tag}),
        json_metadata = <<"{}">>
    }.

wait_done(0) ->
    ok;
wait_done(N) ->
    receive
        {done, _, _} ->
            wait_done(N - 1)
    after 5000 ->
        error(timeout)
    end.
