%%%-------------------------------------------------------------------
%% @doc Point the actor suite at HAL on the in-memory store.
%%
%% Only `actors_SUITE`. The cursor loader does not open a store.
%% The default test profile does not load this hook.
%%
%% One case is skipped. `release_after_poison_event_gone` deletes the
%% only message, then starts again. The next start needs the stream
%% version that delete left behind. HTTP `read_stream_head_version` is
%% a backwards read of one message. After that delete the page's last
%% version is -1, not the stream's current version, so the start
%% appends with expected version -1 and the store rejects it. HAL has
%% no separate head-version route. The other cases use append, read
%% forwards, read backwards, and a head version that still has a
%% message. Actors do not subscribe, do not read all, and do not list
%% streams. The shred double is local. It does not need a crypto
%% application or a HAL route.
%% @end
%%%-------------------------------------------------------------------

-module(actors_hal_hook).

-export([
    id/1,
    init/2,
    pre_init_per_testcase/4,
    post_end_per_testcase/5,
    terminate/1
]).

id(_) ->
    ?MODULE.

init(_, _) ->
    {ok, undefined}.

pre_init_per_testcase(actors_SUITE, release_after_poison_event_gone, Config, State) ->
    ok = actors_ct:set_skip({http_head_version_after_delete, <<
        "HTTP read_stream_head_version is a backwards read. "
        "After delete_message of the only message, last version is -1, "
        "not the stream version delete left behind."
    >>}),
    {Config, State};
pre_init_per_testcase(actors_SUITE, _Case, Config, State) ->
    ok = actors_ct:set_world(fun actors_hal_world:start/0),
    {Config, State};
pre_init_per_testcase(_Suite, _Case, Config, State) ->
    {Config, State}.

post_end_per_testcase(_Suite, _Case, _Config, Return, State) ->
    ok = actors_ct:set_world(undefined),
    {Return, State}.

terminate(_) ->
    ok.
