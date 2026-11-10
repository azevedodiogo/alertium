-- Load with Wireshark or tshark -X lua_script:tools/protocols.lua.
local sc = Proto("subcontrol", "SubControl")
local ec = Proto("eventcast", "EventCast")
local operations = {[0]="OPEN", "CLOSE", "REGISTER", "UNREGISTER", "SUBSCRIBE", "UNSUBSCRIBE", "ANNOUNCE", "WITHDRAW"}
local functions = {[0]="REQUEST", "SUCCESS", "NEGATION", "RESERVED"}
local roles = {[0]="PUBLISHER", "SUBSCRIBER", "BROKER", "RESERVED"}
local kinds = {[0]="PUBLISH", "DELIVER", "ACK", "FORWARD"}
local qos = {[0]="QoS 1", [1]="QoS 2"}
local sf = {
    operation=ProtoField.uint8("subcontrol.operation", "Operation", base.DEC, operations, 0xE0),
    objective=ProtoField.uint8("subcontrol.function", "Function", base.DEC, functions, 0x18),
    sender=ProtoField.uint8("subcontrol.sender", "Sender", base.DEC, roles, 0x06),
    qos=ProtoField.uint8("subcontrol.qos", "QoS", base.DEC, qos, 0x01),
    length=ProtoField.uint16("subcontrol.text_length", "Text length", base.DEC),
    text=ProtoField.string("subcontrol.text", "ID / topic / filter"),
    port=ProtoField.uint16("subcontrol.udp_port", "UDP port", base.DEC),
    reason=ProtoField.uint8("subcontrol.reason", "Negation reason", base.DEC)
}
local ef = {
    kind=ProtoField.uint8("eventcast.kind", "Kind", base.DEC, kinds, 0xC0),
    qos=ProtoField.uint8("eventcast.qos", "QoS", base.DEC, qos, 0x20),
    reserved=ProtoField.uint8("eventcast.reserved", "Reserved", base.HEX, nil, 0x1F),
    tx=ProtoField.uint32("eventcast.transmission_id", "Transmission ID", base.DEC),
    cumulative=ProtoField.uint32("eventcast.cumulative", "Cumulative ACK", base.DEC),
    ack_mask=ProtoField.uint32("eventcast.ack_mask", "Selective ACK mask", base.HEX),
    publication=ProtoField.uint32("eventcast.publication_id", "Publication ID", base.DEC),
    topic_length=ProtoField.uint16("eventcast.topic_length", "Topic length", base.DEC),
    content_length=ProtoField.uint16("eventcast.content_length", "Content length", base.DEC),
    topic=ProtoField.string("eventcast.topic", "Topic"),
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
        elseif text_length then
            item:add(sf.length, buffer(offset+1,2))
            item:add(sf.text, buffer(offset+3,text_length))
            if operation == 0 then item:add(sf.port, buffer(offset+3+text_length,2)) end
        end
        offset = offset + length
    end
end

function ec.dissector(buffer, info, tree)
    info.cols.protocol = "EventCast"
    if buffer:len() < 1 then return end
    local kind = math.floor(buffer(0,1):uint() / 64)
    local item = tree:add(ec, buffer(), kinds[kind])
    item:add(ef.kind, buffer(0,1))
    item:add(ef.reserved, buffer(0,1))
    if buffer:len() < 5 then item:append_text(" (truncated)"); return end
    if kind == 2 then
        if buffer:len() ~= 9 then item:append_text(" (invalid ACK length)"); return end
        item:add(ef.cumulative, buffer(1,4))
        item:add(ef.ack_mask, buffer(5,4))
        return
    end
    item:add(ef.tx, buffer(1,4))
    item:add(ef.qos, buffer(0,1))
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
