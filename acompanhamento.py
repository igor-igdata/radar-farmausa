"""Acompanhamento (aba do painel do Radar, 07/12/2026): resultado no PNCP dos editais acompanhados.

O time de licitação marca no painel os editais do alto custo em que entrou. No fim de cada rodada do
radar do alto custo, este módulo pede ao painel quais editais conferir ("_acompanhar": disputa já
passou e resultado ainda pendente, no máximo um a cada 2 h), lê no PNCP os itens acompanhados e o
resultado de cada um e grava em acomp_pncp (uma linha por resultado; sequencial 0 = item sem
resultado; numero_item "-" = o PNCP não tinha itens). Quem diz se o resultado é nosso é o painel,
pelo CNPJ das empresas do grupo. Nunca derruba a rodada do radar: falha fica para a próxima.
"""
import datetime
import logging
import time

import radar_comum as rc

log = logging.getLogger("radar")
TABELA = "acomp_pncp"
MAX_ITENS_SEM_ESCOLHA = 40   # edital sem item escolhido: confere os primeiros itens do PNCP
PAUSA = 0.5                  # segundos entre consultas ao PNCP


def editais_a_conferir(radar):
    """Lista do painel: [{"url_id": ..., "itens": ["1", "2"]}]. [] se o painel não responder."""
    try:
        r = rc._sb(radar, "GET", "_acompanhar", params={}, prefer="")
    except Exception as e:
        log.warning(f"⚠️ Acompanhamento: o painel não respondeu ({e.__class__.__name__})")
        return []
    if r.status_code != 200:
        log.warning(f"⚠️ Acompanhamento: o painel respondeu {r.status_code}")
        return []
    try:
        lista = r.json()
    except ValueError:
        return []
    return lista if isinstance(lista, list) else []


def resultados_do_item(cnpj, ano, seq, numero):
    r = rc._get_pncp(f"{rc.PNCP}/api/pncp/v1/orgaos/{cnpj}/compras/{ano}/{seq}/itens/{numero}/resultados")
    if r is None:
        return None
    if r.status_code in (204, 404):
        return []
    if r.status_code != 200:
        return None
    j = rc._json(r)
    return j if isinstance(j, list) else []


def linhas_do_edital(url_id, numeros):
    """Linhas de acomp_pncp do edital; None se o PNCP não respondeu (fica para a próxima rodada)."""
    cnpj, ano, seq = rc.partes_url_id(url_id)
    if not cnpj:
        return []
    itens = rc.buscar_itens(cnpj, ano, seq)
    time.sleep(PAUSA)
    if itens is None:
        return None
    escolhidos = set(str(n) for n in numeros or [])
    if escolhidos:
        itens = [i for i in itens if str(i.get("numeroItem")) in escolhidos]
    else:
        itens = itens[:MAX_ITENS_SEM_ESCOLHA]
    agora = datetime.datetime.now(datetime.timezone.utc).isoformat()
    linhas = []
    for it in itens:
        n = str(it.get("numeroItem"))
        base = {
            "url_id": url_id, "numero_item": n, "descricao": rc.descricao_item(it)[:500],
            "quantidade": rc._float(it.get("quantidade")), "valor_estimado": rc._float(it.get("valorUnitarioEstimado")),
            "situacao_item": it.get("situacaoCompraItemNome"), "sequencial": 0, "valor_unitario": None,
            "quantidade_homologada": None, "valor_total": None, "fornecedor": None, "fornecedor_ni": None,
            "porte_fornecedor": None, "data_resultado": None, "situacao_resultado": None, "coletado_em": agora,
        }
        res = []
        if it.get("temResultado"):
            res = resultados_do_item(cnpj, ano, seq, n)
            time.sleep(PAUSA)
            if res is None:
                return None
        if not res:
            linhas.append({**base, "chave": f"{url_id}#{n}#0"})
            continue
        for r in res:
            s = int(r.get("sequencialResultado") or 1)
            linhas.append({**base, "chave": f"{url_id}#{n}#{s}", "sequencial": s,
                           "valor_unitario": rc._float(r.get("valorUnitarioHomologado")),
                           "quantidade_homologada": rc._float(r.get("quantidadeHomologada")),
                           "valor_total": rc._float(r.get("valorTotalHomologado")),
                           "fornecedor": (r.get("nomeRazaoSocialFornecedor") or "")[:200] or None,
                           "fornecedor_ni": r.get("niFornecedor"), "porte_fornecedor": r.get("porteFornecedorNome"),
                           "data_resultado": (r.get("dataResultado") or "")[:19] or None,
                           "situacao_resultado": r.get("situacaoCompraItemResultadoNome")})
    if not linhas:
        # o PNCP não tem os itens: a linha marca a hora da conferência
        linhas.append({"chave": f"{url_id}#-#0", "url_id": url_id, "numero_item": "-", "sequencial": 0, "coletado_em": agora})
    return linhas


def conferir(radar):
    """Confere no PNCP os editais acompanhados que o painel indicar. Nunca levanta exceção."""
    try:
        lista = editais_a_conferir(radar)
        if not lista:
            log.info("📌 Acompanhamento: nenhum edital para conferir no PNCP agora")
            return
        log.info(f"📌 Acompanhamento: conferindo {len(lista)} edital(is) no PNCP")
        gravados = sem_resposta = resultados = 0
        for a in lista:
            url_id = str(a.get("url_id") or "")
            linhas = linhas_do_edital(url_id, a.get("itens") or [])
            if linhas is None:
                sem_resposta += 1
                continue
            if not rc.sb_gravar(radar, "DELETE", TABELA, params={"url_id": f"eq.{url_id}"}, descricao=url_id):
                continue
            if linhas and not rc.sb_gravar(radar, "POST", TABELA, json=linhas, descricao=f"{len(linhas)} linha(s) de {url_id}",
                                           prefer="resolution=merge-duplicates,return=minimal"):
                continue
            gravados += 1
            resultados += sum(1 for l in linhas if l.get("sequencial"))
        log.info(f"📌 Acompanhamento: {gravados} edital(is) conferido(s), {resultados} resultado(s) no PNCP, "
                 f"{sem_resposta} sem resposta do PNCP")
    except Exception as e:
        log.warning(f"⚠️ Acompanhamento: conferência no PNCP falhou ({e!r}); fica para a próxima rodada")
