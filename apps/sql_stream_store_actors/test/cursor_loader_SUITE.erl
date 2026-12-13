%%%-------------------------------------------------------------------
%% @doc SQL loader. No database and no dialect module.
%% @end
%%%-------------------------------------------------------------------

-module(cursor_loader_SUITE).

-export([
    all/0,
    splits_on_exact_op_lines/1,
    rejects_a_schema_that_is_not_an_identifier/1,
    missing_schema_is_ok_without_the_token/1
]).

all() ->
    [
        splits_on_exact_op_lines,
        rejects_a_schema_that_is_not_an_identifier,
        missing_schema_is_ok_without_the_token
    ].

splits_on_exact_op_lines(_Config) ->
    Script = <<
        "-- op: ensure\r\n",
        "CREATE TABLE __schema__.actor_supervisor_cursor (id int);\r\n",
        "-- op: read_cursor\n",
        "SELECT read_from_version, read_from_position\n",
        "-- op: insert_cursor\n",
        "INSERT\n",
        "-- op: update_cursor\n",
        "UPDATE\n"
    >>,
    {ok, Ops} = sql_stream_store_actors_cursor:split_script(Script),
    true = lists:sort(maps:keys(Ops)) =:= lists:sort([ensure, read_cursor, insert_cursor, update_cursor]),
    true = binary:match(maps:get(ensure, Ops), <<"CREATE TABLE __schema__.actor_supervisor_cursor">>) =/= nomatch,
    {ok, Sql} = sql_stream_store_actors_cursor:apply_schema(maps:get(ensure, Ops), <<"dbo">>),
    nomatch = binary:match(Sql, <<"__schema__">>),
    true = binary:match(Sql, <<"dbo.actor_supervisor_cursor">>) =/= nomatch,
    {error, {unknown_op, <<"nope">>}} = sql_stream_store_actors_cursor:split_script(<<"-- op: nope\n">>),
    {error, {unknown_op, <<"insert_key">>}} = sql_stream_store_actors_cursor:split_script(<<"-- op: insert_key\n">>).

rejects_a_schema_that_is_not_an_identifier(_Config) ->
    {error, {invalid_schema, <<"dbo;drop">>}} =
        sql_stream_store_actors_cursor:apply_schema(<<"__schema__.t">>, <<"dbo;drop">>),
    {error, {invalid_schema, <<>>}} =
        sql_stream_store_actors_cursor:apply_schema(<<"__schema__.t">>, <<>>),
    {error, {invalid_schema, undefined}} =
        sql_stream_store_actors_cursor:apply_schema(<<"__schema__.t">>, undefined).

missing_schema_is_ok_without_the_token(_Config) ->
    {ok, <<"SELECT 1">>} = sql_stream_store_actors_cursor:apply_schema(<<"SELECT 1">>, undefined).
