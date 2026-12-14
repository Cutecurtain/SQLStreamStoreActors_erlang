%%%-------------------------------------------------------------------
%% @doc gen_event wrapper. The user module is not a gen_event behaviour.
%%
%% Drops types this handler must not see, decodes `json_data`, and
%% calls `handle_event/2`. The callback receives `{Type, Body}`. It
%% does not receive `#stream_message{}`. This process keeps the
%% message. A raise exits with `{fold_failed, Ref}` from
%% `sql_stream_store_actors_fold:ref/2`. The ref has no exception
%% term and no event body.
%%
%% Missing `handle_event/2` does not raise. That handler stays at the
%% seed. Do not special-case type `<<"state">>`.
%%
%% `Drop` is the filter. A later directory handler uses the same
%% wrapper with a different list.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_handler).

-behaviour(gen_event).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    init/1,
    handle_event/2,
    handle_call/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

init(#{module := Module, state := State, drop := Drop}) when is_atom(Module), is_list(Drop) ->
    {ok, #{module => Module, state => State, drop => Drop}}.

handle_event(Messages, Handler) when is_list(Messages) ->
    {ok, lists:foldl(fun apply_message/2, Handler, Messages)};
handle_event(Message, Handler) ->
    {ok, apply_message(Message, Handler)}.

handle_call(state, #{state := State} = Handler) ->
    {ok, State, Handler};
handle_call({code_change, OldVsn, Extra}, Handler) ->
    case change(OldVsn, Handler, Extra) of
        {ok, Handler1} ->
            {ok, ok, Handler1};
        {error, Reason} ->
            %% Leave this handler. The shell returns the error.
            {ok, {error, Reason}, Handler}
    end;
handle_call(_Request, Handler) ->
    {ok, {error, bad_request}, Handler}.

handle_info(_Info, Handler) ->
    {ok, Handler}.

terminate(_Arg, _Handler) ->
    ok.

%% Direct upgrade of this wrapper. Same user callback as the shell path.
code_change(OldVsn, Handler, Extra) ->
    change(OldVsn, Handler, Extra).

apply_message(#stream_message{type = Type} = Message, #{drop := Drop} = Handler) ->
    case lists:member(Type, Drop) of
        true ->
            Handler;
        false ->
            deliver(Message, Handler)
    end.

deliver(#stream_message{type = Type, json_data = Json} = Message, #{module := Module, state := State} = Handler) ->
    case exported(Module, handle_event, 2) of
        false ->
            Handler;
        true ->
            try
                Body = sql_stream_store_actors_io:decode(Json),
                Module:handle_event({Type, Body}, State)
            of
                State1 ->
                    Handler#{state => State1}
            catch
                _:_ ->
                    %% Outside the try. gen_event reports this reason,
                    %% not the callback's exception.
                    exit({fold_failed, sql_stream_store_actors_fold:ref(Message, <<"fold_failed">>)})
            end
    end.

%% `gen_statem` is `/4` and returns `{ok, Name, Data}`. The other
%% behaviours are `/3`. A module with neither leaves its seed.
change(OldVsn, #{module := Module, state := State} = Handler, Extra) ->
    case change_user(Module, OldVsn, State, Extra) of
        {ok, State1} ->
            {ok, Handler#{state => State1}};
        skip ->
            {ok, Handler};
        {error, Reason} ->
            {error, Reason}
    end.

change_user(Module, OldVsn, {Name, Data} = State, Extra) ->
    case statem_callback(Module) of
        true ->
            change_statem(Module, OldVsn, Name, Data, Extra);
        false ->
            change_server(Module, OldVsn, State, Extra)
    end;
change_user(Module, OldVsn, State, Extra) ->
    change_server(Module, OldVsn, State, Extra).

change_statem(Module, OldVsn, Name, Data, Extra) ->
    case exported(Module, code_change, 4) of
        false ->
            skip;
        true ->
            try Module:code_change(OldVsn, Name, Data, Extra) of
                {ok, Name1, Data1} ->
                    {ok, {Name1, Data1}};
                {error, Reason} ->
                    {error, Reason};
                _Other ->
                    {error, bad_return}
            catch
                _:Reason ->
                    {error, Reason}
            end
    end.

change_server(Module, OldVsn, State, Extra) ->
    case exported(Module, code_change, 3) of
        false ->
            skip;
        true ->
            try Module:code_change(OldVsn, State, Extra) of
                {ok, State1} ->
                    {ok, State1};
                {error, Reason} ->
                    {error, Reason};
                _Other ->
                    {error, bad_return}
            catch
                _:Reason ->
                    {error, Reason}
            end
    end.

statem_callback(Module) ->
    case code:ensure_loaded(Module) of
        {module, Module} ->
            lists:member(
                sql_stream_store_actors_gen_statem,
                behaviour_names(Module:module_info(attributes))
            );
        {error, _} ->
            false
    end.

behaviour_names(Attrs) ->
    lists:flatten([
        attr(behaviour, Attrs),
        attr(behavior, Attrs)
    ]).

attr(Name, [{Name, Values} | _]) when is_list(Values) ->
    Values;
attr(Name, [_ | Rest]) ->
    attr(Name, Rest);
attr(_, []) ->
    [].

exported(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).
