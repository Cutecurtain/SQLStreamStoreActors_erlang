%%%-------------------------------------------------------------------
%% @doc This supervisor exists so the release handler can see actor
%% pids. It does not start actors.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_sup).

-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    %% A registry crash restarts the registry, not the application.
    %% Actors are not children of this supervisor.
    Flags = #{strategy => one_for_one, intensity => 1, period => 5},
    %% Not an OTP supervisor. The type is how release_handler decides
    %% to recurse. Actors stay workers in that list, or this walk
    %% would enter the user tree twice.
    Upgrade = #{
        id => sql_stream_store_actors_upgrade,
        start => {sql_stream_store_actors_upgrade, start_link, []},
        restart => permanent,
        shutdown => 5000,
        type => supervisor,
        modules => [sql_stream_store_actors_upgrade]
    },
    {ok, {Flags, [Upgrade]}}.
