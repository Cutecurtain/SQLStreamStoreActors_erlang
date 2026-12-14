%%%-------------------------------------------------------------------
%% @doc Entry point for the server shell, the client, and the smoke run.
%%
%%   ./server postgres
%%   ./server postgres encrypted
%%   ./client Alice
%%   ./smoke sqlite
%% @end
%%%-------------------------------------------------------------------

-module(chat).

-export([main/1, port/0, room_id/0]).

-spec port() -> 4077.
port() ->
    4077.

-spec room_id() -> binary().
room_id() ->
    <<"lobby">>.

-spec main([string()]) -> no_return().
main(Args) ->
    _ = io:setopts([{encoding, unicode}]),
    main_1(Args).

main_1(["server", Dialect]) ->
    server(Dialect, "plain");
main_1(["server", Dialect, Mode]) ->
    server(Dialect, Mode);
main_1(["client", Name]) ->
    chat_client:start(Name);
main_1(["smoke", Dialect]) ->
    smoke(Dialect, "plain");
main_1(["smoke", Dialect, Mode]) ->
    smoke(Dialect, Mode);
main_1(_) ->
    usage(),
    halt(1).

server(Dialect0, Mode0) ->
    case {dialect(Dialect0), mode(Mode0)} of
        {{ok, Dialect}, {ok, Mode}} ->
            boot(Dialect, Mode);
        _ ->
            usage(),
            halt(1)
    end.

boot(Dialect, Mode) ->
    case chat_store:start(Dialect, Mode) of
        {ok, World} ->
            case chat_hub:start_link(maps:get(store, World), maps:get(cursor, World), #{
                port => port(),
                id => room_id()
            }) of
                {ok, Hub} ->
                    banner(World),
                    print_status(chat_hub:status(Hub)),
                    commands(Hub),
                    chat_hub:stop(Hub),
                    chat_store:stop(World),
                    halt(0);
                {error, Reason} ->
                    chat_store:stop(World),
                    fail(Reason)
            end;
        {error, Reason} ->
            fail(Reason)
    end.

smoke(Dialect0, Mode0) ->
    case {dialect(Dialect0), mode(Mode0)} of
        {{ok, Dialect}, {ok, Mode}} ->
            try chat_smoke:run(Dialect, Mode) of
                ok ->
                    halt(0);
                {error, Reason} ->
                    fail(Reason)
            catch
                Class:Reason:Stack ->
                    io:format("~p:~p~n~p~n", [Class, Reason, Stack]),
                    halt(1)
            end;
        _ ->
            usage(),
            halt(1)
    end.

commands(Hub) ->
    io:format("crash kills the room actor. the tree starts that room again. a later start of the supervisor opens the same child from the directory.~n"),
    io:format("Ctrl-C this process and start it again. clients join and get the history.~n"),
    io:format("history, who, quit~n"),
    loop(Hub).

loop(Hub) ->
    case io:get_line("> ") of
        eof ->
            ok;
        {error, _} ->
            ok;
        Line ->
            case string:trim(Line) of
                "crash" ->
                    crash(Hub),
                    loop(Hub);
                "history" ->
                    print_status(chat_hub:status(Hub)),
                    loop(Hub);
                "who" ->
                    Who = maps:get(who, chat_hub:status(Hub)),
                    io:format("~ts~n", [names(Who)]),
                    loop(Hub);
                "quit" ->
                    ok;
                "" ->
                    loop(Hub);
                _ ->
                    io:format("crash, history, who, quit~n"),
                    loop(Hub)
            end
    end.

crash(Hub) ->
    io:format("killing the room actor~n"),
    case chat_hub:crash(Hub) of
        {ok, History, Version} ->
            io:format("room has ~b event(s). stream version ~b~n", [length(History), Version]),
            io:format("claims and renewals are in that version. they are not messages.~n"),
            print_messages(History);
        {error, Reason} ->
            io:format("restart failed: ~p~n", [Reason])
    end.

banner(#{dialect := Dialect, mode := Mode, where := Where} = World) ->
    io:format("lobby~n"),
    io:format("  ~s, ~s, ~s~n", [Dialect, mode_label(Mode), Where]),
    io:format("  listen 127.0.0.1:~b~n", [port()]),
    case maps:get(container, World, undefined) of
        undefined ->
            ok;
        _Name ->
            io:format("  container removed when this process exits~n")
    end.

print_status(#{history := History, version := Version}) ->
    io:format("~b event(s), stream version ~b~n", [length(History), Version]),
    print_messages(History).

print_messages(History) ->
    lists:foreach(fun print_event/1, History).

print_event({said, From, Text}) ->
    io:format("[~ts] ~ts~n", [From, Text]);
print_event({joined, Name}) ->
    io:format("~ts joined~n", [Name]);
print_event({left, Name}) ->
    io:format("~ts left~n", [Name]);
print_event({typing, Name}) ->
    io:format("~ts is typing~n", [Name]);
print_event({idle, Name}) ->
    io:format("~ts stopped typing~n", [Name]);
print_event(Other) ->
    io:format("~p~n", [Other]).

names([]) ->
    "(nobody)";
names(Names) ->
    iolist_to_binary(lists:join(", ", Names)).

mode_label(plain) ->
    "not encrypted";
mode_label(encrypted) ->
    "encrypted".

dialect("postgres") -> {ok, postgres};
dialect("mysql") -> {ok, mysql};
dialect("sqlite") -> {ok, sqlite};
dialect("mssql") -> {ok, mssql};
dialect(_) -> error.

mode("plain") -> {ok, plain};
mode("encrypted") -> {ok, encrypted};
mode(_) -> error.

usage() ->
    io:format(
        "server <postgres|mysql|sqlite|mssql> [plain|encrypted]~n"
        "client <name>~n"
        "smoke <postgres|mysql|sqlite|mssql> [plain|encrypted]~n",
        []
    ).

fail(Reason) ->
    io:format("failed: ~p~n", [Reason]),
    halt(1).
