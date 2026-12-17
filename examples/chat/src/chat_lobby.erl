%%%-------------------------------------------------------------------
%% @doc Supervisor with no domain handler.
%%
%% The directory is the library's, not this module.
%% @end
%%%-------------------------------------------------------------------

-module(chat_lobby).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1]).

init(_Args) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}}.
