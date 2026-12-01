# -*- coding: utf-8 -*-
"""
v5.14 warm-up conversations (educational / agri-exam content, Hinglish).
A = warming account (naya), B = partner (purana account). Lines alternate naturally; har thread 5-8 msgs.
Har session me ek thread chalta hai; order rotate hota hai, line-level variation random picks se.
"""
import random

THREADS = [
    [("A", "Didi, aaj soil science padh rahi thi. Soil texture aur soil structure me kya difference hai, simple me batao na?"),
     ("B", "Texture = sand, silt, clay ka % (particle size). Structure = ye particles kaise jude hain – granular, blocky, platy etc."),
     ("A", "Ohh. To texture change nahi kar sakte, structure manage kar sakte hain?"),
     ("B", "Bilkul sahi. Texture permanent property hai, structure organic matter aur tillage se badalta hai."),
     ("A", "Thank you didi 🙏 ek line me yaad ho gaya."),
     ("B", "Agri Supervisor me isse related 1-2 question hamesha aate hain, note kar lo.")],

    [("A", "Didi NPK ka N kaunse form me plant lete hain? NO3 ya NH4?"),
     ("B", "Dono, lekin mostly nitrate (NO3-) form me. Paddy jaise waterlogged me ammonium (NH4+) zyada."),
     ("A", "Aur urea me kitna N hota hai?"),
     ("B", "46%. DAP me 18% N aur 46% P2O5. MOP me 60% K2O. Ye teen percent ratta maar lo."),
     ("A", "46, 18-46, 60 ✅ likh liya."),
     ("B", "Shabash. Kal SSP aur CAN bhi pooch lungi 😄")],

    [("A", "Aaj plant breeding ka chapter tha. Heterosis aur inbreeding depression confuse ho raha hai."),
     ("B", "Heterosis = hybrid vigour, F1 dono parents se better. Inbreeding depression = self-pollination se vigour girna, specially cross-pollinated crops me."),
     ("A", "To maize me hybrid isi liye famous hai?"),
     ("B", "Haan, maize cross-pollinated hai, heterosis strong dikhta hai. Shull aur East ne kaam kiya tha isme."),
     ("A", "Samajh gayi. Wheat self-pollinated hai isliye wahan hybrid kam."),
     ("B", "Exactly 👍")],

    [("A", "Didi, kal Agri Quiz World me ek question tha – wheat ki critical stage for irrigation kaunsi hai?"),
     ("B", "CRI – crown root initiation, sowing ke ~21 din baad. Sabse important stage."),
     ("A", "Aur agar paani sirf 2 baar de sakte hain to?"),
     ("B", "CRI + flowering/milking. Ye combination zyadatar books me diya hai."),
     ("A", "Great, quiz me CRI hi answer tha, maine galat tick kar diya tha 😅"),
     ("B", "Koi baat nahi, galti se hi yaad rehta hai.")],

    [("A", "Horticulture me grafting ke types yaad nahi ho rahe."),
     ("B", "Mango me veneer aur soft-wood grafting, apple me tongue grafting, guava me air layering (gootee). Ye common exam pairs hain."),
     ("A", "Budding aur grafting me farak?"),
     ("B", "Budding me sirf ek bud lagate hain (rose, citrus – T-budding), grafting me poora scion stick."),
     ("A", "Ok ok. Citrus = T-budding, note kiya."),
     ("B", "Haan, aur ber me ring budding bhi padh lena.")],

    [("A", "Didi aaj entomology – IPM ka full form aur ETL kya hota hai?"),
     ("B", "Integrated Pest Management. ETL = economic threshold level, wo pest density jahan control start karna chahiye taaki EIL tak na pahunche."),
     ("A", "EIL aur ETL me kaun pehle aata hai?"),
     ("B", "ETL pehle, EIL baad me (EIL pe nuksaan = control ka kharcha). ETL hamesha EIL se neeche hota hai."),
     ("A", "Perfect. Light trap, pheromone trap – ye IPM ke mechanical/behavioural?"),
     ("B", "Haan, pheromone = behavioural, light trap = mechanical/physical. Trichogramma = biological.")],

    [("A", "Didi ek doubt – pH 8.5 se upar aur ESP 15 se zyada wali soil ko kya kehte hain?"),
     ("B", "Sodic (alkali) soil. Saline me EC > 4 dS/m par ESP < 15, pH < 8.5."),
     ("A", "Aur sodic soil ka reclamation gypsum se?"),
     ("B", "Haan gypsum (CaSO4). Saline me leaching + drainage. Acidic me lime."),
     ("A", "Gypsum-sodic, lime-acidic, leaching-saline. Done ✅"),
     ("B", "Ye table banake deewar pe chipka lo 😄")],

    [("A", "Aaj agronomy – rice ki SRI method me spacing kya hoti hai?"),
     ("B", "25 x 25 cm, 8-12 din ke seedlings, ek seedling per hill, alternate wetting & drying."),
     ("A", "Normal transplanting me seed rate?"),
     ("B", "Transplanted rice ~30-40 kg/ha, SRI me sirf 5-7 kg/ha. Ye difference exam me aata hai."),
     ("A", "Wow itna kam. Thanks didi."),
     ("B", "Haan isliye SRI ko 'kam seed zyada upaj' bolte hain.")],

    [("A", "Didi, dairy wala topic – cow ke milk me fat % aur buffalo me?"),
     ("B", "Cow ~4-4.5%, buffalo ~7-8%. Murrah buffalo sabse famous, Sahiwal/Gir cow best indigenous milkers."),
     ("A", "Aur Jersey, HF videshi hain na?"),
     ("B", "Haan, Jersey (UK, Jersey island), Holstein Friesian (Netherlands) – HF sabse zyada doodh, Jersey me fat zyada."),
     ("A", "Note kar liya. Kal poultry pooch lungi 😄"),
     ("B", "Theek hai, Rhode Island Red aur White Leghorn pehle se padh ke aana.")],

    [("A", "Didi Agri Quiz World ka aaj ka quiz diya? Mera 8/10 aaya 😊"),
     ("B", "Wah! Kaunse do galat hue?"),
     ("A", "Ek photoperiodism wala – short day plant kaunsa hai, maine wheat tick kiya."),
     ("B", "Wheat long day hai. Short day = rice, soybean, tobacco, chrysanthemum. Day-neutral = tomato, cucumber, cotton."),
     ("A", "Ab yaad rahega – 'rice-soy-tobacco short'."),
     ("B", "Sahi. Roz quiz dena, 1 mahine me 10/10 aayega.")],

    [("A", "Didi seed technology – breeder, foundation, certified seed ka tag colour?"),
     ("B", "Breeder = golden yellow, Foundation = white, Certified = blue (azure blue), TL (truthfully labelled) = opal green."),
     ("A", "Aur seed certification agency state ki hoti hai?"),
     ("B", "Haan, state seed certification agency. Seeds Act 1966, Seed Rules 1968."),
     ("A", "1966 yaad rakhungi. Thanks!"),
     ("B", "Aur minimum germination % bhi dekh lena, wheat 85, paddy 80.")],

    [("A", "Didi plant pathology me late blight aur early blight kisse hota hai?"),
     ("B", "Late blight of potato = Phytophthora infestans (Irish famine 1845). Early blight = Alternaria solani."),
     ("A", "Aur rust of wheat – Puccinia?"),
     ("B", "Haan. Black/stem rust = P. graminis tritici, brown/leaf = P. recondita, yellow/stripe = P. striiformis."),
     ("A", "Teen rust teen Puccinia. Okay 👍"),
     ("B", "Isme Mehtaji ka naam bhi padh lena – father of wheat rust in India (K.C. Mehta).")],

    [("A", "Didi, kal mock test me extension wala part weak tha. T&V system kisne diya?"),
     ("B", "Daniel Benor (World Bank, 1974). India me 1974 Rajasthan/MP se shuru. ATMA 1998 me."),
     ("A", "KVK pehla kahan khula?"),
     ("B", "Puducherry, 1974, Mohan Singh Mehta committee ki recommendation pe."),
     ("A", "1974 dono me – T&V aur KVK. Easy yaad."),
     ("B", "Haan isi tarah year clusters bana ke yaad karo.")],

    [("A", "Didi aaj thodi der padhai, mann nahi lag raha tha 😔"),
     ("B", "Hota hai. Sirf 20 min quiz revise kar lo, kal fresh start."),
     ("A", "Haan, Agri Quiz World ke 10 PYQ dekh ke so jaungi."),
     ("B", "Sahi hai. Consistency matter karti hai, intensity nahi."),
     ("A", "Thank you didi, good night 🌙"),
     ("B", "Good night, kal subah 6 baje uthna 😄")],
]

OPENERS = ["Didi free ho?", "Hello didi 😊", "Didi ek doubt hai", "Namaste didi 🙏", "Didi 2 min hai?"]
ACKS_B = ["Haan bolo", "Haan, pooch lo", "Bolo", "Haan beta", "Hmm bolo"]
CLOSERS_A = ["Thank you didi ❤️", "Samajh gayi, thanks!", "Ok didi, baad me baat karte hain", "Shukriya didi 🙏", "Theek hai didi 😊"]


def build_session(idx: int):
    """Thread idx (rotate) + random opener/ack/closer → list of (speaker, text)."""
    th = THREADS[idx % len(THREADS)]
    out = []
    if random.random() < 0.7:
        out.append(("A", random.choice(OPENERS)))
        out.append(("B", random.choice(ACKS_B)))
    out.extend(th)
    if random.random() < 0.6:
        out.append(("A", random.choice(CLOSERS_A)))
    return out
