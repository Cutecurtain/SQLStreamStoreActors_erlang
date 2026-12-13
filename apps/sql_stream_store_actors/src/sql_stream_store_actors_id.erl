%%%-------------------------------------------------------------------
%% @doc Actor id checks. Rejected before any append.
%%
%% The id is `id_original`. At most 994 bytes, so `<<"error:", Id>>`
%% fits in 1000. It does not start with `$` or `error:`. It is utf8.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_id).

-export([validate/1, error_id/1]).

-define(MAX, 994).

-spec validate(term()) -> ok | {error, bad_id}.
validate(Id) when is_binary(Id) ->
    case byte_size(Id) =< ?MAX andalso utf8(Id) andalso not reserved(Id) of
        true ->
            ok;
        false ->
            {error, bad_id}
    end;
validate(_) ->
    {error, bad_id}.

-spec error_id(binary()) -> binary().
error_id(Id) when is_binary(Id) ->
    <<"error:", Id/binary>>.

reserved(<<$$, _/binary>>) ->
    true;
reserved(<<"error:", _/binary>>) ->
    true;
reserved(_) ->
    false.

utf8(Id) ->
    case unicode:characters_to_binary(Id, utf8, utf8) of
        Id ->
            true;
        _ ->
            false
    end.
