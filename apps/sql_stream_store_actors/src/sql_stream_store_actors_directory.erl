%%%-------------------------------------------------------------------
%% @doc Directory handler. Not the user module.
%%
%% The user wrapper calls `handle_event/2` with `{Type, Body}` and
%% does not pass `#stream_message{}`. This fold needs
%% `stream_version`, `position`, and `message_id`, so it is its own
%% `gen_event` module.
%%
%% `gen_event:sync_notify` delivers the version-0 domain read to every
%% handler. That batch includes events before the cursor. Applying it
%% would reopen a child a forced cursor skipped. Notify does not move
%% the directory. Apply only through
%% `gen_event:call(Manager, Id, {apply, Messages})`, which runs
%% `sql_stream_store_actors_fold:directory/2`. The rules stay in that
%% function. A fold error is `{error, {fold_failed, Ref}}`. The ref
%% comes from the fold. No exception term, no event body.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_directory).

-behaviour(gen_event).

-export([
    handler_id/0,
    init/1,
    handle_event/2,
    handle_call/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-spec handler_id() -> {module(), directory}.
handler_id() ->
    {?MODULE, directory}.

init(Acc) when is_map(Acc) ->
    {ok, Acc}.

%% A bare message from notify, including the version-0 domain batch,
%% is a no-op. Lease types and user types do not change the directory.
handle_event(_Event, Acc) ->
    {ok, Acc}.

handle_call({apply, Messages}, Acc) when is_list(Messages) ->
    case sql_stream_store_actors_fold:directory(Messages, Acc) of
        {ok, Acc1} ->
            {ok, {ok, Acc1}, Acc1};
        {error, {fold_failed, _Ref}} = Error ->
            {ok, Error, Acc}
    end;
handle_call(state, Acc) ->
    {ok, Acc, Acc};
handle_call(_Request, Acc) ->
    {ok, {error, bad_request}, Acc}.

handle_info(_Info, Acc) ->
    {ok, Acc}.

terminate(_Arg, _Acc) ->
    ok.

code_change(_Old, Acc, _Extra) ->
    {ok, Acc}.
