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

%% OTP 27 deprecates `format_status/2`. Keep the legacy callback for
%% a user module that only exports that arity.
-compile(nowarn_deprecated_callback).

-export([
    init/1,
    handle_event/2,
    handle_call/2,
    handle_info/2,
    terminate/2,
    code_change/3,
    format_status/1,
    format_status/2,
    wraps_domain/0
]).

%% Present from 1.2.5. Runtime uses this to tell a wrapped reply from
%% a bare domain that happens to be `{domain, _}`.
-spec wraps_domain() -> true.
wraps_domain() ->
    true.

init(#{module := Module, state := State, drop := Drop}) when is_atom(Module), is_list(Drop) ->
    {ok, #{module => Module, state => State, drop => Drop}}.

handle_event(Messages, Handler) when is_list(Messages) ->
    {ok, lists:foldl(fun apply_message/2, Handler, Messages)};
handle_event(Message, Handler) ->
    {ok, apply_message(Message, Handler)}.

%% Wrap the domain. `gen_event:call` returns `{error, bad_module}` or
%% `{error, {'EXIT', Reason}}` when this handler is missing or has
%% crashed. A bare domain may itself be `{error, _}`.
handle_call(state, #{state := State} = Handler) ->
    {ok, {domain, State}, Handler};
%% A corrupt handler must crash the call. Do not fall through to
%% `bad_request`, and do not put the handler map in the reason.
handle_call(state, _Handler) ->
    error(bad_handler_state);
handle_call({code_change, OldVsn, Extra}, Handler) ->
    case change_events(OldVsn, Handler, Extra) of
        {ok, Events} ->
            %% State stays. The shell appends. `handle_event/2` applies.
            {ok, {ok, Events}, Handler};
        {error, Reason} ->
            {ok, {error, Reason}, Handler}
    end;
handle_call(_Request, Handler) ->
    {ok, {error, bad_request}, Handler}.

handle_info(_Info, Handler) ->
    {ok, Handler}.

terminate(_Arg, _Handler) ->
    ok.

%% Direct upgrade of this wrapper. It has no store, so it does not
%% ask the user for facts. The shell does.
code_change(_OldVsn, Handler, _Extra) ->
    {ok, Handler}.

%% OTP calls this handler, not the user module. Forward when the
%% user exports `format_status`. Otherwise hide the domain.
-spec format_status(map()) -> map().
format_status(Status) ->
    sql_stream_store_actors_runtime:format_handler_status(Status).

-spec format_status(normal | terminate, list()) -> term().
format_status(Opt, StatusData) ->
    sql_stream_store_actors_runtime:format_handler_status(Opt, StatusData).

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

%% `gen_statem` is `/4`. The other behaviours are `/3`. A module
%% with neither returns no facts. Library Extra is not the user's.
change_events(OldVsn, #{module := Module, state := State}, Extra) ->
    case sql_stream_store_actors_runtime:library_upgrade(Extra) of
        true ->
            {ok, []};
        false ->
            change_user(Module, OldVsn, State, Extra)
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
            {ok, []};
        true ->
            try Module:code_change(OldVsn, Name, Data, Extra) of
                {ok, Events} ->
                    events(Events);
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
            {ok, []};
        true ->
            try Module:code_change(OldVsn, State, Extra) of
                {ok, Events} ->
                    events(Events);
                {error, Reason} ->
                    {error, Reason};
                _Other ->
                    {error, bad_return}
            catch
                _:Reason ->
                    {error, Reason}
            end
    end.

events(Events) ->
    case event_list(Events) of
        true ->
            {ok, Events};
        false ->
            {error, bad_return}
    end.

event_list([]) ->
    true;
event_list([{Type, _Body} | Rest]) when is_binary(Type) ->
    event_list(Rest);
event_list(_) ->
    false.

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
