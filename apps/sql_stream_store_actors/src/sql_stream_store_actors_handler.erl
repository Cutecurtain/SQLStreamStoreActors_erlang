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
handle_call(_Request, Handler) ->
    {ok, {error, bad_request}, Handler}.

handle_info(_Info, Handler) ->
    {ok, Handler}.

terminate(_Arg, _Handler) ->
    ok.

code_change(_Old, Handler, _Extra) ->
    {ok, Handler}.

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

exported(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).
