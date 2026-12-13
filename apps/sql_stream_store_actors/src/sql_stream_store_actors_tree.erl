%%%-------------------------------------------------------------------
%% @doc OTP supervisor for children that are open and not quarantined.
%%
%% Quarantined children are not in this child list. A failed
%% `start_child` is an error return. It is not an exit of `init`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_tree).

-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link(?MODULE, []).

init([]) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}}.
