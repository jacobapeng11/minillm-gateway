"""Synthetic Chinese office records. No customer documents or contact details."""

vendors = ['样例' + label + '公司' for label in '甲乙丙丁戊己庚辛壬癸']
places = [f'示例部门{i}' for i in range(1, 10)]
mater = {'财务': ('《年末关账差异台账》《对账补充说明》', '已核销、待核销、部分挂账、待付款、退回重审、待供应商核对', '对账小组逐单核实含税金额、回款日期、凭证号及发票状态。跨期调整必须保留原凭证与复核流水。'), '人资': ('《地区用工规则汇编》《人员申请与审批记录》', '已提交、待直属主管、待共享中心、已复核、待补件、退回修订', '制度条款执行时间和历史草案存在差异。人员使用内部编号，审批记录中的最终生效结论覆盖历史附件。'), '法务': ('《采购协议与补充条款》《履约验收记录》', '原协议、修订稿、交付确认、延期确认、待签收、解除申请', '合同附件分批签署。对照签署日期与条款编号后确认最终内容。遇到多版约定，要保留原版本及替代版本的来源。')}


def make_messages(domain, seed, rows):
    title, states, detail = mater[domain]
    states = states.split('、')
    ref = '专项-' + str(seed) + '-最终纪要'
    codes = [f'K{seed}S{i}{(seed + i * 17) % 97:02d}' for i in (1, 2, 3)]
    rows_text = []
    for i in range(rows):
        idx = i + 1
        company = vendors[(i + seed) % len(vendors)]
        dept = places[(i * 3 + seed) % len(places)]
        year = 2025 + i % 2
        month = (i * 5 + seed) % 12 + 1
        day = (i * 7 + seed) % 28 + 1
        clause = f'{idx % 22 + 1}.{idx % 13 + 1}.{idx % 7 + 1}'
        money = round((i * 1723 + seed) % 910000 / 7.2, 2)
        firstline = f'【{domain}记录 {seed}-{idx:05d}】{year}年{month}月{day}日，{dept}与{company}就批次 {seed * 101 + i * 7:07d} 留档，事项状态为{states[(i + seed) % len(states)]}，引用条款 {clause}。'
        body = detail + f'该行台账金额 {money:.2f} 元，复核单 {year % 100:02d}-{(i * 13 + seed) % 9900:04d}。'
        rows_text.append(firstline + body)
        if idx in (3, rows // 2, rows - 2):
            part = (3, rows // 2, rows - 2).index(idx) + 1
            rows_text.append(f'【{ref} 第{part}节】本节唯一生效核验码为 {codes[part - 1]}。此前草稿号 D{seed}-{part} 已废止。该节结论已由复核人签署生效。')
    history = rows_text[:rows // 3]
    later = rows_text[rows // 3:]
    messages = [{'role': 'system', 'content': '你是企业内部资料助手。请以用户提交的附件为准。历史草稿与最终纪要冲突时，以最终纪要为准，避免臆造。'}, {'role': 'user', 'content': f'我正在整理{domain}事项。以下是第一批材料{title}，请先记住。我随后会补充第二批材料和问题。\n' + '\n'.join(history)}, {'role': 'assistant', 'content': '已收到第一批资料。我等你提供第二批材料后再核对版本和最终生效内容。'}, {'role': 'user', 'content': '下面是第二批材料和后续记录。\n' + '\n'.join(later) + f'\n\n请在全部两批资料中找到《{ref}》的第1、2、3节，按顺序给出各节唯一生效核验码并标注节号。只输出三行，请勿采用历史草稿号。'}]
    return (messages, codes)
