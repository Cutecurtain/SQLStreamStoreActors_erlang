%%%-------------------------------------------------------------------
%% @doc Cursor state machine, SQL loader, and the adapter behaviour.
%%
%% Frozen adapter contract. A dialect implements this and nothing else.
%% It does not fold, does not call `sql_stream_store`, and does not
%% decide who starts. The full contract is `docs/cursor.md`.
%%
%% ```
%% -callback exec(term(), binary(), [param()]) ->
%%     {ok, rows()} | {ok, non_neg_integer()} | duplicate | {error, term()}.
%% -callback exec_script(term(), binary()) -> ok | {error, term()}.
%% ```
%%
%% `param()` is `{text, binary()} | {int, integer()}`. `rows()` is a
%% list of lists. Cells are `binary()`, `integer()`, `boolean()`, or
%% `null`. Unique violation on `insert_cursor` is the atom `duplicate`,
%% not `{error, duplicate}`. No row from `read_cursor` is `{ok, []}`.
%%
%% `start_link/1` is not a callback. Every adapter returns
%% `{ok, {cursor, Module, State}}`. `State` is a map the machine can
%% read. It contains `app`, the dialect application, and `schema`
%% when the SQL file uses `__schema__`. This module does not name a
%% dialect. It loads `filename:join(code:priv_dir(App),
%% "actor_supervisor_cursor.sql")`. A bare pid is not a map. Do not
%% `maps:get` it. The connection stays inside the adapter process.
%%
%% SQL is split on lines that are exactly `-- op: <name>`. Ops:
%% `ensure`, `read_cursor`, `insert_cursor`, `update_cursor`. No child
%% table. No child op. `read_cursor` columns, in order:
%% `read_from_version`, `read_from_position`. A schema name is
%% substituted for `__schema__` only when it matches
%% `^[A-Za-z_][A-Za-z0-9_]*$`.
%%
%% Bind order:
%%
%% * `read_cursor` — `{text, SupervisorIdOriginal}`
%% * `insert_cursor` — `{text, SupervisorIdOriginal}, {int, ReadFromVersion}, {int, ReadFromPosition}`
%% * `update_cursor` — `{text, SupervisorIdOriginal}, {int, ReadFromVersion}, {int, ReadFromPosition}`
%%
%% `{int, _}` is a signed integer that must survive as a 64-bit value.
%% `insert_cursor` looks up `streams.id_internal` from `id_original`.
%% It does not take `id_internal` as a parameter. `{ok, 0}` is a
%% missing `streams` row. `duplicate` is a unique violation. Do not
%% collapse those into each other.
%%
%% A successful read is `{ok, none}` or `{ok, {Version, Position}}`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_cursor).

-export([
    ensure_schema/1,
    read_cursor/2,
    insert_cursor/4,
    update_cursor/4,
    force/4,
    split_script/1,
    apply_schema/2
]).

-export_type([cursor/0, param/0, rows/0, cell/0, bound/0]).

-callback exec(term(), binary(), [param()]) ->
    {ok, rows()} | {ok, non_neg_integer()} | duplicate | {error, term()}.
-callback exec_script(term(), binary()) -> ok | {error, term()}.

-type cursor() :: {cursor, module(), term()}.
-type param() :: {text, binary()} | {int, integer()}.
-type cell() :: binary() | integer() | boolean() | null.
-type rows() :: [[cell()]].
-type bound() :: {integer(), integer()}.

-define(SCHEMA_RE, <<"^[A-Za-z_][A-Za-z0-9_]*$">>).

-spec ensure_schema(cursor()) -> ok | {error, {schema, term()}}.
ensure_schema({cursor, sql_stream_store_actors_cursor_memory, Tab}) ->
    sql_stream_store_actors_cursor_memory:ensure_schema(Tab);
ensure_schema({cursor, Mod, State} = Cursor) ->
    case statement(Cursor, ensure) of
        {ok, Sql} ->
            case Mod:exec_script(State, Sql) of
                ok ->
                    ok;
                {error, Reason} ->
                    {error, {schema, Reason}}
            end;
        {error, Reason} ->
            {error, {schema, Reason}}
    end.

-spec read_cursor(cursor(), binary()) -> {ok, none | bound()} | {error, term()}.
read_cursor({cursor, sql_stream_store_actors_cursor_memory, Tab}, Id) when is_binary(Id) ->
    sql_stream_store_actors_cursor_memory:read(Tab, Id);
read_cursor(Cursor, Id) when is_binary(Id) ->
    case exec_op(Cursor, read_cursor, [{text, Id}]) of
        {ok, []} ->
            {ok, none};
        {ok, [[Version, Position]]} when is_integer(Version), is_integer(Position) ->
            {ok, {Version, Position}};
        {ok, Other} ->
            {error, {bad_cursor_row, Other}};
        duplicate ->
            {error, {unexpected_duplicate, read_cursor}};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_exec, Other}}
    end.

-spec insert_cursor(cursor(), binary(), integer(), integer()) ->
    ok | duplicate | {error, term()}.
insert_cursor({cursor, sql_stream_store_actors_cursor_memory, Tab}, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    sql_stream_store_actors_cursor_memory:insert(Tab, Id, Version, Position);
insert_cursor(Cursor, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    Params = [{text, Id}, {int, Version}, {int, Position}],
    case exec_op(Cursor, insert_cursor, Params) of
        {ok, N} when is_integer(N), N >= 1 ->
            ok;
        {ok, 0} ->
            {error, {missing_stream, Id}};
        {ok, []} ->
            {error, {missing_stream, Id}};
        {ok, [[_Version, _Position]]} ->
            ok;
        duplicate ->
            duplicate;
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_exec, Other}}
    end.

-spec update_cursor(cursor(), binary(), integer(), integer()) -> ok | {error, term()}.
update_cursor({cursor, sql_stream_store_actors_cursor_memory, Tab}, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    sql_stream_store_actors_cursor_memory:update(Tab, Id, Version, Position);
update_cursor(Cursor, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    Params = [{text, Id}, {int, Version}, {int, Position}],
    case exec_op(Cursor, update_cursor, Params) of
        {ok, N} when is_integer(N), N >= 0 ->
            ok;
        {ok, []} ->
            ok;
        duplicate ->
            {error, {unexpected_duplicate, update_cursor}};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {unexpected_exec, Other}}
    end.

%% Test hook. Not an adapter op. Production actor code does not call
%% this. The forbidden cursor write is forced here so the skip stays
%% visible.
-spec force(cursor(), binary(), integer(), integer()) -> ok.
force({cursor, sql_stream_store_actors_cursor_memory, Tab}, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    sql_stream_store_actors_cursor_memory:force(Tab, Id, Version, Position);
force(Cursor, Id, Version, Position)
    when is_binary(Id), is_integer(Version), is_integer(Position) ->
    case read_cursor(Cursor, Id) of
        {ok, none} ->
            case insert_cursor(Cursor, Id, Version, Position) of
                ok ->
                    ok;
                duplicate ->
                    update_cursor(Cursor, Id, Version, Position);
                {error, _} = Error ->
                    Error
            end;
        {ok, {_Version, _Position}} ->
            update_cursor(Cursor, Id, Version, Position);
        {error, _} = Error ->
            Error
    end.

%% Split on lines that are exactly `-- op: <name>`. A trailing CR is
%% ignored. The op line itself is not part of the statement.
-spec split_script(binary()) -> {ok, #{atom() => binary()}} | {error, term()}.
split_script(Bin) when is_binary(Bin) ->
    split_lines(binary:split(Bin, <<"\n">>, [global]), undefined, [], #{}).

-spec apply_schema(binary(), binary() | undefined) -> {ok, binary()} | {error, term()}.
apply_schema(Sql, undefined) when is_binary(Sql) ->
    case binary:match(Sql, <<"__schema__">>) of
        nomatch ->
            {ok, Sql};
        _ ->
            {error, {invalid_schema, undefined}}
    end;
apply_schema(Sql, Schema) when is_binary(Sql), is_binary(Schema) ->
    case re:run(Schema, ?SCHEMA_RE, [{capture, none}]) of
        match ->
            {ok, binary:replace(Sql, <<"__schema__">>, Schema, [global])};
        nomatch ->
            {error, {invalid_schema, Schema}}
    end;
apply_schema(Sql, Schema) when is_binary(Sql) ->
    {error, {invalid_schema, Schema}}.

exec_op({cursor, Mod, State} = Cursor, Op, Params) ->
    case statement(Cursor, Op) of
        {ok, Sql} ->
            Mod:exec(State, Sql, Params);
        {error, _} = Error ->
            Error
    end.

statement(Cursor, Op) ->
    case load(Cursor) of
        {ok, Ops} ->
            case maps:find(Op, Ops) of
                {ok, Sql} ->
                    {ok, Sql};
                error ->
                    {error, {missing_op, Op}}
            end;
        {error, _} = Error ->
            Error
    end.

load({cursor, _Mod, State}) ->
    case app_of(State) of
        {ok, App} ->
            load_app(App, schema_of(State));
        {error, _} = Error ->
            Error
    end.

%% A bare pid is not a map. Do not call `maps:get` on it.
app_of(State) when is_map(State) ->
    case maps:find(app, State) of
        {ok, App} when is_atom(App) ->
            {ok, App};
        {ok, Other} ->
            {error, {missing_app, Other}};
        error ->
            {error, {missing_app, State}}
    end;
app_of(State) ->
    {error, {missing_app, State}}.

schema_of(State) when is_map(State) ->
    maps:get(schema, State, undefined);
schema_of(_State) ->
    undefined.

load_app(App, Schema) ->
    Key = {?MODULE, App, Schema},
    case persistent_term:get(Key, undefined) of
        undefined ->
            case read_app(App, Schema) of
                {ok, Ops} = Ok ->
                    persistent_term:put(Key, Ops),
                    Ok;
                {error, _} = Error ->
                    Error
            end;
        Ops ->
            {ok, Ops}
    end.

read_app(App, Schema) when is_atom(App) ->
    case load_application(App) of
        ok ->
            case code:priv_dir(App) of
                Priv when is_list(Priv) ->
                    Path = filename:join(Priv, "actor_supervisor_cursor.sql"),
                    case file:read_file(Path) of
                        {ok, Bin} ->
                            prepare(Bin, Schema);
                        {error, Reason} ->
                            {error, {script_not_found, Path, Reason}}
                    end;
                {error, Reason} ->
                    {error, {priv_dir, Reason}}
            end;
        {error, _} = Error ->
            Error
    end.

load_application(App) ->
    case application:load(App) of
        ok ->
            ok;
        {error, {already_loaded, App}} ->
            ok;
        {error, Reason} ->
            {error, {priv_dir, Reason}}
    end.

prepare(Bin, Schema) ->
    case split_script(Bin) of
        {ok, Ops} ->
            case missing_op(Ops) of
                ok ->
                    apply_ops(Ops, Schema);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

missing_op(Ops) ->
    Required = [ensure, read_cursor, insert_cursor, update_cursor],
    case [Op || Op <- Required, not maps:is_key(Op, Ops)] of
        [] ->
            ok;
        [Op | _] ->
            {error, {missing_op, Op}}
    end.

apply_ops(Ops, Schema) ->
    apply_ops(maps:to_list(Ops), Schema, #{}).

apply_ops([], _Schema, Acc) ->
    {ok, Acc};
apply_ops([{Op, Sql} | Rest], Schema, Acc) ->
    case apply_schema(Sql, Schema) of
        {ok, Sql1} ->
            apply_ops(Rest, Schema, Acc#{Op => Sql1});
        {error, _} = Error ->
            Error
    end.

split_lines([], Op, Acc, Map) ->
    case store(Map, Op, Acc) of
        {error, _} = Error ->
            Error;
        Map1 ->
            {ok, Map1}
    end;
split_lines([Line0 | Rest], Op, Acc, Map) ->
    Line = strip_cr(Line0),
    case Line of
        <<"-- op: ", Name/binary>> ->
            case store(Map, Op, Acc) of
                {error, _} = Error ->
                    Error;
                Map1 ->
                    case op_atom(string:trim(Name)) of
                        {ok, Atom} ->
                            split_lines(Rest, Atom, [], Map1);
                        {error, _} = Error ->
                            Error
                    end
            end;
        _ ->
            split_lines(Rest, Op, [Line | Acc], Map)
    end.

store(Map, undefined, _Acc) ->
    Map;
store(Map, Op, Acc) ->
    case maps:is_key(Op, Map) of
        true ->
            {error, {duplicate_op, Op}};
        false ->
            Map#{Op => iolist_to_binary(lists:join(<<"\n">>, lists:reverse(Acc)))}
    end.

op_atom(<<"ensure">>) ->
    {ok, ensure};
op_atom(<<"read_cursor">>) ->
    {ok, read_cursor};
op_atom(<<"insert_cursor">>) ->
    {ok, insert_cursor};
op_atom(<<"update_cursor">>) ->
    {ok, update_cursor};
op_atom(Name) ->
    {error, {unknown_op, Name}}.

strip_cr(<<>>) ->
    <<>>;
strip_cr(Line) ->
    case binary:last(Line) of
        $\r ->
            binary:part(Line, 0, byte_size(Line) - 1);
        _ ->
            Line
    end.
