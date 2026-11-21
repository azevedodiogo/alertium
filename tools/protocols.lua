-- Carregar no Wireshark ou executar tshark -X lua_script:tools/protocols.lua.
local sc = Proto("subcontrol", "SubControl")
local ec = Proto("eventcast", "EventCast")
local operations = {[0]="OPEN", "CLOSE", "REGISTER", "UNREGISTER", "SUBSCRIBE", "UNSUBSCRIBE", "ANNOUNCE", "WITHDRAW"}
local functions = {[0]="REQUEST", "SUCCESS", "NEGATION", "RESERVED"}
local roles = {[0]="PUBLISHER", "SUBSCRIBER", "BROKER", "RESERVED"}
local kinds = {[0]="PUBLISH", "DELIVER", "ACK", "FORWARD"}
local peer_payloads = {[0]="TEXT_FILTER", "ID_FILTER", "DEFINE", "DEFINE_FILTER"}
local qos = {[0]="QoS 1", [1]="QoS 2"}
local sf = {
    operation=ProtoField.uint8("subcontrol.operation", "Operation", base.DEC, operations, 0xE0),
    objective=ProtoField.uint8("subcontrol.function", "Function", base.DEC, functions, 0x18),
    sender=ProtoField.uint8("subcontrol.sender", "Sender", base.DEC, roles, 0x06),
    qos=ProtoField.uint8("subcontrol.qos", "QoS", base.DEC, qos, 0x01),
    length=ProtoField.uint16("subcontrol.text_length", "Text length", base.DEC),
    text=ProtoField.string("subcontrol.text", "ID / topic / filter"),
    port=ProtoField.uint16("subcontrol.udp_port", "UDP port", base.DEC),
    listen_port=ProtoField.uint16("subcontrol.listen_port", "TCP listening port", base.DEC),
    body_length=ProtoField.uint16("subcontrol.peer_body_length", "Peer body length", base.DEC),
    peer_payload=ProtoField.uint8("subcontrol.peer_payload", "Peer payload", base.DEC, peer_payloads),
    depth=ProtoField.uint8("subcontrol.topic_depth", "Topic depth", base.DEC),
    topic_id=ProtoField.uint16("subcontrol.topic_id", "Topic component ID (0 = wildcard)", base.DEC),
    reason=ProtoField.uint8("subcontrol.reason", "Negation reason", base.DEC)
}
local ef = {
    kind=ProtoField.uint8("eventcast.kind", "Kind", base.DEC, kinds, 0xC0),
    qos=ProtoField.uint8("eventcast.qos", "QoS", base.DEC, qos, 0x20),
    reserved=ProtoField.uint8("eventcast.reserved", "Reserved", base.HEX, nil, 0x1F),
    compact=ProtoField.uint8("eventcast.compact", "Compact FORWARD", base.DEC, nil, 0x10),
    tx=ProtoField.uint32("eventcast.transmission_id", "Transmission ID", base.DEC),
    cumulative=ProtoField.uint32("eventcast.cumulative", "Cumulative ACK", base.DEC),
    ack_mask=ProtoField.uint32("eventcast.ack_mask", "Selective ACK mask", base.HEX),
    publication=ProtoField.uint32("eventcast.publication_id", "Publication ID", base.DEC),
    topic_length=ProtoField.uint16("eventcast.topic_length", "Topic length", base.DEC),
    content_length=ProtoField.uint16("eventcast.content_length", "Content length", base.DEC),
    topic=ProtoField.string("eventcast.topic", "Topic"),
    region_id=ProtoField.uint16("eventcast.region_id", "Region ID", base.DEC),
    station_id=ProtoField.uint16("eventcast.station_id", "Station ID", base.DEC),
    metric_id=ProtoField.uint16("eventcast.metric_id", "Metric ID", base.DEC),
    content=ProtoField.bytes("eventcast.content", "Content")
}
local sc_fields = {}
local ec_fields = {}
for _, field in pairs(sf) do sc_fields[#sc_fields+1] = field end
for _, field in pairs(ef) do ec_fields[#ec_fields+1] = field end
sc.fields = sc_fields
ec.fields = ec_fields

function sc.dissector(buffer, info, tree)
    info.cols.protocol = "SubControl"
    local offset = 0
    while offset < buffer:len() do
        local control = buffer(offset,1):uint()
        local operation = math.floor(control / 32)
        local objective = math.floor(control / 8) % 4
        local sender = math.floor(control / 2) % 4
        local broker_open = operation == 0 and objective == 0 and sender == 2
        local peer_update = operation >= 6 and objective == 0 and sender == 2
        local length = 1
        local text_length = nil
        if objective == 3 then
            tree:add(sc, buffer(offset)):append_text(" (reserved function; framing unknown)")
            return
        elseif objective == 2 then
            length = 2
        elseif operation == 0 or (objective == 0 and operation >= 2) then
            if buffer:len() - offset < 3 then
                info.desegment_offset = offset
                info.desegment_len = 3 - (buffer:len() - offset)
                return
            end
            text_length = buffer(offset+1,2):uint()
            length = 3 + text_length + (operation == 0 and 2 or 0)
            if broker_open then length = length + 2 end
            if peer_update then length = length + 1 end
        end
        if buffer:len() - offset < length then
            info.desegment_offset = offset
            info.desegment_len = length - (buffer:len() - offset)
            return
        end
        local item = tree:add(sc, buffer(offset,length), operations[operation] .. " " .. functions[objective])
        item:add(sf.operation, buffer(offset,1))
        item:add(sf.objective, buffer(offset,1))
        item:add(sf.sender, buffer(offset,1))
        if objective == 0 and (operation == 2 or operation == 4 or operation == 6) then
            item:add(sf.qos, buffer(offset,1))
        end
        if objective == 2 then
            item:add(sf.reason, buffer(offset+1,1))
        elseif peer_update then
            item:add(sf.body_length, buffer(offset+1,2))
            item:add(sf.peer_payload, buffer(offset+3,1))
            local subtype = buffer(offset+3,1):uint()
            if subtype == 0 then
                item:add(sf.text, buffer(offset+4,text_length))
            elseif subtype == 1 and (text_length == 4 or text_length == 6) then
                for i = 0, text_length - 2, 2 do
                    item:add(sf.topic_id, buffer(offset+4+i,2))
                end
            elseif (subtype == 2 or subtype == 3) and text_length >= 1 then
                local depth = buffer(offset+4,1):uint()
                item:add(sf.depth, buffer(offset+4,1))
                if depth >= 1 and depth <= 3 and text_length > 1 + 2 * depth then
                    for i = 0, depth - 1 do
                        item:add(sf.topic_id, buffer(offset+5+2*i,2))
                    end
                    item:add(sf.text, buffer(offset+5+2*depth,text_length-1-2*depth))
                else
                    item:append_text(" (invalid definition)")
                end
            else
                item:append_text(" (invalid peer payload)")
            end
        elseif text_length then
            item:add(sf.length, buffer(offset+1,2))
            item:add(sf.text, buffer(offset+3,text_length))
            if operation == 0 then item:add(sf.port, buffer(offset+3+text_length,2)) end
            if broker_open then item:add(sf.listen_port, buffer(offset+5+text_length,2)) end
        end
        offset = offset + length
    end
end

function ec.dissector(buffer, info, tree)
    info.cols.protocol = "EventCast"
    if buffer:len() < 1 then return end
    local control = buffer(0,1):uint()
    local kind = math.floor(control / 64)
    local compact = kind == 3 and math.floor(control / 16) % 2 == 1
    local item = tree:add(ec, buffer(), kinds[kind])
    item:add(ef.kind, buffer(0,1))
    if kind == 3 then item:add(ef.compact, buffer(0,1)) end
    if not compact then item:add(ef.reserved, buffer(0,1)) end
    if buffer:len() < 5 then item:append_text(" (truncated)"); return end
    if kind == 2 then
        if buffer:len() ~= 9 then item:append_text(" (invalid ACK length)"); return end
        item:add(ef.cumulative, buffer(1,4))
        item:add(ef.ack_mask, buffer(5,4))
        return
    end
    item:add(ef.tx, buffer(1,4))
    item:add(ef.qos, buffer(0,1))
    if compact then
        if buffer:len() < 17 then item:append_text(" (truncated)"); return end
        local content_length = buffer(9,2):uint()
        if buffer:len() ~= 17 + content_length then item:append_text(" (invalid lengths)"); return end
        item:add(ef.publication, buffer(5,4))
        item:add(ef.content_length, buffer(9,2))
        item:add(ef.region_id, buffer(11,2))
        item:add(ef.station_id, buffer(13,2))
        item:add(ef.metric_id, buffer(15,2))
        item:add(ef.content, buffer(17,content_length))
        return
    end
    if buffer:len() < 13 then item:append_text(" (truncated)"); return end
    item:add(ef.publication, buffer(5,4))
    item:add(ef.topic_length, buffer(9,2))
    item:add(ef.content_length, buffer(11,2))
    local topic_length = buffer(9,2):uint()
    local content_length = buffer(11,2):uint()
    if buffer:len() ~= 13 + topic_length + content_length then
        item:append_text(" (invalid lengths)")
        return
    end
    item:add(ef.topic, buffer(13,topic_length))
    item:add(ef.content, buffer(13+topic_length,content_length))
end

DissectorTable.get("tcp.port"):add(7310, sc)
DissectorTable.get("udp.port"):add(7311, ec)
