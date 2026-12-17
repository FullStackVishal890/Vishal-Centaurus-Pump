import gvl
import pyads
import time
for allcontroller in gvl.parameter_list[0]["controllers"]:
    print("##",allcontroller['controller_net_id'])
    # for controller in allcontroller:
    #     print("=-=->",controller['controller_net_id'])
plc_in = ''
plc_out = ''
print("==>",gvl.parameter_list[0]['controllers'][0]['controller_net_id'])
print("-->",gvl.controller_port)
def check_controller_availability():
    global plc_in
    global plc_out
    isControllerAvailable = False
    while isControllerAvailable == False:
        print(f"Trying to connect to Centaurus pump controller on {gvl.parameter_list[0]['controllers'][0]['controller_net_id']}, port:{gvl.controller_port}")
        try:
             for allcontroller in gvl.parameter_list[0]["controllers"]:
                
                plc_in = pyads.Connection(allcontroller["controller_net_id"], gvl.controller_port)
                plc_out = pyads.Connection(allcontroller["controller_net_id"], gvl.controller_port)
                plc_in.open()
                plc_out.open()
                isControllerAvailable = plc_in.read_by_name('GVL.controller_available', pyads.PLCTYPE_BOOL)
                print(isControllerAvailable)
        except:
            print("...unable to connect to controller")
            time.sleep(10)
    

def setLightingAuto(x):
    plc_out.write_by_name('GVL.lightingOctopusAuto', x, pyads.PLCTYPE_BOOL)

def startLightGroup(num):
    plc_out.write_by_name('GVL.light_group_' + str(num) + '_command', False, pyads.PLCTYPE_BOOL)
    print("starting Light group " + str(num))

def stopLightGroup(num):
    plc_out.write_by_name('GVL.light_group_' + str(num) + '_command', True, pyads.PLCTYPE_BOOL)
    print("stopping Light Group " + str(num))

# def toggle_fan(x):

#     # global fan_status

#     if x != gvl.fan_status:
#         plc_out.write_by_name('GVL.output_fan', x, pyads.PLCTYPE_BOOL)
#         print("Sending command to fan:{}".format({x}))
#         gvl.fan_status = x