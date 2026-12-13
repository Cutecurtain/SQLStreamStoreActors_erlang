%%%-------------------------------------------------------------------
%% @doc ETS cursor. One row per supervisor. No foreign key.
%%
%% The in-memory store has no `streams` table. This table is the same
%% operation as the SQL cursor so the cursor tests run without a
%% database. `exec/3` and `exec_script/2` are the behaviour. The
%% machine does not use them for this module.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_cursor_memory).

-behaviour(sql_stream_store_actors_cursor).

-export([
    start_link/0,
    start_link/1,
    ensure_schema/1,
    read/2,
    insert/4,
    update/4,
    force/4,
    exec/3,
    exec_script/2
]).

-spec start_link() -> {ok, {cursor, module(), ets:tid()}}.
start_link() ->
    start_link(#{}).

-spec start_link(map()) -> {ok, {cursor, module(), ets:tid()}}.
start_link(_Opts) ->
    Tab = ets:new(?MODULE, [set, public]),
    {ok, {cursor, ?MODULE, Tab}}.

-spec ensure_schema(ets:tid()) -> ok.
ensure_schema(_Tab) ->
    ok.

-spec read(ets:tid(), binary()) -> {ok, none | {integer(), integer()}}.
read(Tab, Id) when is_binary(Id) ->
    case ets:lookup(Tab, Id) of
        [] ->
            {ok, none};
        [{Id, Version, Position}] ->
            {ok, {Version, Position}}
    end.

%% `duplicate` is the unique-violation atom. A lost race leaves the row.
-spec insert(ets:tid(), binary(), integer(), integer()) -> ok | duplicate.
insert(Tab, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    case ets:insert_new(Tab, {Id, Version, Position}) of
        true ->
            ok;
        false ->
            duplicate
    end.

-spec update(ets:tid(), binary(), integer(), integer()) -> ok.
update(Tab, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    case ets:lookup(Tab, Id) of
        [] ->
            ok;
        [_] ->
            ets:insert(Tab, {Id, Version, Position}),
            ok
    end.

%% Test hook. Production actor code does not call this. A version past
%% an open event is the forbidden write; the test forces the row so
%% the skip stays visible.
-spec force(ets:tid(), binary(), integer(), integer()) -> ok.
force(Tab, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    ets:insert(Tab, {Id, Version, Position}),
    ok.

-spec exec(ets:tid(), binary(), [sql_stream_store_actors_cursor:param()]) -> {ok, []}.
exec(_Tab, _Sql, _Params) ->
    {ok, []}.

-spec exec_script(ets:tid(), binary()) -> ok.
exec_script(_Tab, _Sql) ->
    ok.
