%%%-------------------------------------------------------------------
%% @doc Pure fold. Directory events do not change domain state.
%% State events do not change the directory.
%%
%% A fold that raises is `{error, {fold_failed, Ref}}`. `Ref` has no
%% exception term and no event body.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_fold).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    directory/1,
    directory/2,
    oldest_bound/1,
    apply_state/3,
    ref/2
]).

-spec directory([#stream_message{}]) -> {ok, map()} | {error, {fold_failed, map()}}.
directory(Messages) when is_list(Messages) ->
    directory(Messages, #{}).

-spec oldest_bound(map()) -> none | {integer(), integer()}.
oldest_bound(Directory) when is_map(Directory) ->
    Active = [Child || Child <- maps:values(Directory), active(Child)],
    case Active of
        [] ->
            none;
        [First | Rest] ->
            Oldest = lists:foldl(fun older/2, First, Rest),
            {maps:get(open_version, Oldest), maps:get(open_position, Oldest)}
    end.

-spec apply_state(module(), [#stream_message{}], term()) ->
    {ok, term()} | {error, {fold_failed, map()}}.
apply_state(Module, Messages, State) when is_atom(Module), is_list(Messages) ->
    apply_state(Module, Messages, State, exported(Module, fold, 2)).

-spec ref(#stream_message{}, binary()) -> map().
ref(#stream_message{} = Message, Kind) when is_binary(Kind) ->
    #{
        id => Message#stream_message.stream_id,
        version => Message#stream_message.stream_version,
        message_id => Message#stream_message.message_id,
        position => Message#stream_message.position,
        kind => Kind
    }.

-spec directory([#stream_message{}], map()) -> {ok, map()} | {error, {fold_failed, map()}}.
directory([], Directory) ->
    {ok, Directory};
directory([Message | Rest], Directory) ->
    try apply_dir(Message, Directory) of
        Directory1 ->
            directory(Rest, Directory1)
    catch
        _:_ ->
            {error, {fold_failed, ref(Message, <<"fold_failed">>)}}
    end.

apply_dir(#stream_message{type = <<"child_opened">>, json_data = Json} = Message, Directory) ->
    Body = sql_stream_store_actors_io:decode(Json),
    Id = maps:get(<<"id_original">>, Body),
    case maps:get(Id, Directory, undefined) of
        #{status := open} ->
            Directory;
        _ ->
            Directory#{Id => #{
                status => open,
                open_version => Message#stream_message.stream_version,
                open_position => Message#stream_message.position,
                open_message_id => Message#stream_message.message_id,
                module => maps:get(<<"module">>, Body),
                args => maps:get(<<"args">>, Body, #{})
            }}
    end;
apply_dir(#stream_message{type = <<"child_closed">>} = Message, Directory) ->
    set_status(Directory, child_id(Message), closed);
apply_dir(#stream_message{type = <<"child_quarantined">>} = Message, Directory) ->
    Id = child_id(Message),
    case maps:get(Id, Directory, undefined) of
        #{status := closed} ->
            Directory;
        undefined ->
            Directory#{Id => #{status => quarantined}};
        Child ->
            Directory#{Id => Child#{status => quarantined}}
    end;
apply_dir(#stream_message{type = <<"child_released">>} = Message, Directory) ->
    Id = child_id(Message),
    case maps:get(Id, Directory, undefined) of
        #{status := quarantined} = Child ->
            Directory#{Id => Child#{status => open}};
        _ ->
            Directory
    end;
apply_dir(_Message, Directory) ->
    Directory.

set_status(Directory, Id, Status) ->
    case maps:get(Id, Directory, undefined) of
        undefined ->
            Directory#{Id => #{status => Status}};
        Child ->
            Directory#{Id => Child#{status => Status}}
    end.

child_id(#stream_message{json_data = Json}) ->
    Body = sql_stream_store_actors_io:decode(Json),
    maps:get(<<"id_original">>, Body).

apply_state(_Module, _Messages, State, false) ->
    {ok, State};
apply_state(Module, Messages, State, true) ->
    fold_state(Module, Messages, State).

fold_state(_Module, [], State) ->
    {ok, State};
fold_state(Module, [#stream_message{type = <<"state">>, json_data = Json} = Message | Rest], State) ->
    Body = sql_stream_store_actors_io:decode(Json),
    try Module:fold(Body, State) of
        State1 ->
            fold_state(Module, Rest, State1)
    catch
        _:_ ->
            {error, {fold_failed, ref(Message, <<"fold_failed">>)}}
    end;
fold_state(Module, [_Message | Rest], State) ->
    fold_state(Module, Rest, State).

active(#{status := open}) ->
    true;
active(#{status := quarantined}) ->
    true;
active(_) ->
    false.

older(Child, Acc) ->
    case maps:get(open_version, Child) < maps:get(open_version, Acc) of
        true ->
            Child;
        false ->
            Acc
    end.

exported(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).
