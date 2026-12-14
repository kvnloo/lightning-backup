defmodule LightningWeb.API.MeController do
  @moduledoc """
  The signed-in person: their account, their own project memberships with
  what each lets them do, and their personal access tokens, which they may
  revoke. Only `/api/v3` routes here.

  A caller with no account of its own, the service account or a repo
  connection, gets 403 `forbidden`.

  `GET /api/v3/me/memberships` and `GET /api/v3/me/tokens` are paginated. Each
  takes `page` (default 1) and `page_size` (default 10, at most 100).
  """
  use LightningWeb, :controller

  alias Lightning.Accounts
  alias Lightning.Projects
  alias LightningWeb.API.FallbackController
  alias LightningWeb.API.Filters
  alias LightningWeb.API.Request
  alias LightningWeb.Plugs.AuthorizeAction

  action_fallback FallbackController

  # First, so every answer from this controller, refusals too, has the
  # version's view.
  plug LightningWeb.API.Version, v3: LightningWeb.API.V3.MeJSON

  plug AuthorizeAction,
       {:users, :read_own_account} when action in [:show, :memberships, :tokens]

  plug AuthorizeAction, {:users, :delete_own_token} when action == :delete_token

  @doc """
  The caller's account: email, names, whether MFA is set up, the instance
  `role`, and what the settings page shows: when they joined, their contact
  preference, a scheduled deletion and whether GitHub is connected.
  """
  @spec show(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def show(conn, _params),
    do: render(conn, "show.json", user: conn.assigns.scope.actor, conn: conn)

  @doc """
  A page of the caller's memberships, each with its role and the abilities the
  project's policy gives it, in the projects `GET /api/v3/projects` lists, by
  project name.
  """
  @spec memberships(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def memberships(conn, params) do
    page =
      Projects.paginate_memberships_for(
        conn.assigns.scope,
        Filters.page(params)
      )

    render(conn, "memberships.json", page: page, conn: conn)
  end

  @doc """
  A page of the caller's own personal access tokens, newest first, none of
  them whole.
  """
  @spec tokens(Plug.Conn.t(), map()) :: Plug.Conn.t()
  def tokens(conn, params) do
    page =
      Accounts.paginate_api_tokens(
        conn.assigns.scope.actor,
        Filters.page(params)
      )

    render(conn, "tokens.json", page: page, conn: conn)
  end

  @doc """
  Revokes one of the caller's own personal access tokens, the one making the
  request included, and answers 204. The token is looked up only among the
  caller's own, so another person's token is 404 like an id no token has.
  """
  @spec delete_token(Plug.Conn.t(), map()) :: Plug.Conn.t() | {:error, term()}
  def delete_token(conn, _params) do
    with {:ok, id} <- Request.id(Request.param(conn, "id")),
         {:ok, _token} <-
           Accounts.delete_api_token(conn.assigns.scope.actor, id) do
      send_resp(conn, :no_content, "")
    end
  end
end
