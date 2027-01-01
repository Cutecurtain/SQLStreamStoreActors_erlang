%%%-------------------------------------------------------------------
%% @doc MySQL key rows. A prefix of `id_original` is not the unique key.
%% @end
%%%-------------------------------------------------------------------

-module(mysql_keys_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2,
    prefix_ids_are_two_key_rows/1
]).

suite() ->
    [{timetrap, {minutes, 3}}].

init_per_suite(Config) ->
    Config.

end_per_suite(Config) ->
    try sql_stream_store_mysql_container:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f sql-stream-store-tests-mysql >/dev/null 2>&1"),
    Config.

all() ->
    [prefix_ids_are_two_key_rows].

init_per_testcase(_Case, Config) ->
    try
        start_keys(Config)
    catch
        Class:Reason:Stack ->
            remove_mysql_container(),
            erlang:raise(Class, Reason, Stack)
    end.

start_keys(Config) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_mysql),
    {ok, _} = application:ensure_all_started(sql_stream_store_crypto),
    {ok, _} = application:ensure_all_started(sql_stream_store_crypto_mysql),
    ok = sql_stream_store_mysql_container:ensure_started(),
    ok = utf8mb4_server(),
    {ok, Fixture} = sql_stream_store_mysql_fixture:start(),
    Database = maps:get(database, Fixture),
    Connect = connect_fun(Database),
    {ok, Keys} = sql_stream_store_crypto_mysql:start_link(#{connect => Connect}),
    Inner = maps:get(store, Fixture),
    {ok, Store} = sql_stream_store_crypto:start_link(Inner, #{keys => Keys}),
    ok = sql_stream_store_crypto:ensure_schema(Store),
    [{fixture, Fixture}, {keys, Keys}, {store, Store}, {connect, Connect} | Config].

remove_mysql_container() ->
    try sql_stream_store_mysql_container:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f sql-stream-store-tests-mysql >/dev/null 2>&1"),
    ok.

end_per_testcase(_Case, Config) ->
    _ = sql_stream_store:dispose(?config(store, Config)),
    sql_stream_store_mysql_fixture:stop(?config(fixture, Config)).

prefix_ids_are_two_key_rows(Config) ->
    Store = ?config(store, Config),
    ok = append(Store, <<"pre">>),
    ok = append(Store, <<"prefix">>),
    Rows = key_rows(Config, [<<"pre">>, <<"prefix">>]),
    2 = length(Rows),
    [HashA, HashB] = [Hash || {_Id, Hash} <- Rows],
    true = HashA =/= HashB,
    32 = byte_size(HashA),
    32 = byte_size(HashB),
    {ok, #{key_material := A, algorithm := <<"AES-256-GCM">>, wrapped := false}} =
        sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"pre">>),
    {ok, #{key_material := B}} =
        sql_stream_store_crypto_keys:read_key(?config(keys, Config), <<"prefix">>),
    true = A =/= B,
    32 = byte_size(A).

append(Store, Id) ->
    {ok, _} = sql_stream_store:append_to_stream(Store, Id, ?EXPECTED_VERSION_NO_STREAM, [
        #new_stream_message{
            message_id = sql_stream_store_actors_io:message_id(),
            type = <<"state">>,
            json_data = <<"{}">>,
            json_metadata = <<"{}">>
        }
    ]),
    ok.

key_rows(Config, Ids) ->
    Connect = ?config(connect, Config),
    {ok, Conn} = Connect(),
    try
        ok = mysql:query(Conn, <<"SET NAMES utf8mb4">>),
        Marks = lists:join(<<",">>, [<<"?">> || _ <- Ids]),
        Sql = <<"SELECT id_original, id_hash FROM stream_encryption_keys WHERE id_original IN (",
            (iolist_to_binary(Marks))/binary, ")">>,
        {ok, _Cols, Rows} = mysql:query(Conn, Sql, Ids),
        [{to_bin(Id), to_bin(Hash)} || [Id, Hash] <- Rows]
    after
        _ = mysql:stop(Conn)
    end.

to_bin(Bin) when is_binary(Bin) ->
    Bin;
to_bin(List) when is_list(List) ->
    list_to_binary(List).

utf8mb4_server() ->
    {ok, Conn} = mysql:start_link(sql_stream_store_mysql_container:connection_opts(undefined)),
    try
        ok = mysql:query(Conn, <<"SET GLOBAL character_set_server = utf8mb4">>),
        ok = mysql:query(Conn, <<"SET GLOBAL collation_server = utf8mb4_unicode_ci">>)
    after
        _ = mysql:stop(Conn)
    end.

connect_fun(Database) ->
    Opts = lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ),
    fun() -> mysql:start_link(Opts) end.
