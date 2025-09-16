import requests
from prefect import flow, task
from transformers import AutoModelForCausalLM, AutoTokenizer, pipeline
from prefect.blocks.system import Secret
import gspread
from oauth2client.service_account import ServiceAccountCredentials
import os
import time
import re


def rephrase_quote_improved_gpt2(quote: str) -> str:
    """Improved version using GPT-2 with better prompting"""
    if not quote:
        return "Stay motivated and keep pushing forward!"
    
    model_name = "gpt2-medium"  # Use medium version for better quality
    
    # Load model + tokenizer
    tokenizer = AutoTokenizer.from_pretrained(model_name)
    model = AutoModelForCausalLM.from_pretrained(model_name, torch_dtype="auto")
    tokenizer.pad_token = tokenizer.eos_token

    # Create text generation pipeline
    generator = pipeline("text-generation", model=model, tokenizer=tokenizer)

    # Better structured prompt
    motivational_templates = [
        f"Original wisdom: \"{quote}\"\nEmpowering version: ",
        f"Transform this into motivation: \"{quote}\"\nMotivational quote: ",
        f"Make this inspiring: \"{quote}\"\nInspiring message: ",
    ]
    
    best_result = ""
    
    # Try multiple templates and pick the best one
    for template in motivational_templates:
        try:
            output = generator(
                template, 
                max_new_tokens=60,
                temperature=0.7,
                do_sample=True,
                num_return_sequences=1,
                pad_token_id=tokenizer.eos_token_id,
                eos_token_id=tokenizer.eos_token_id,
                repetition_penalty=1.2
            )
            
            generated_text = output[0]["generated_text"]
            
            # Extract the motivational part
            parts = generated_text.split(": ")
            if len(parts) > 1:
                result = parts[-1].strip()
                # Clean up the result
                result = clean_generated_text(result)
                
                if len(result) > len(best_result) and is_complete_sentence(result):
                    best_result = result
                    
        except Exception as e:
            print(f"Error with template: {e}")
            continue
    
    return best_result if best_result else f"Let this inspire you: {quote}"



def rephrase_quote_rule_based(quote: str) -> str:
    """Rule-based approach for more consistent results"""
    if not quote:
        return "Believe in yourself and achieve greatness!"
    
    # Motivational prefixes and suffixes
    prefixes = [
        "Remember: ",
        "Believe this: ",
        "Let this inspire you: ",
        "Here's your motivation: ",
        "Take this to heart: ",
        "Your daily reminder: ",
        "Words to live by: ",
        "Fuel your success: ",
    ]
    
    suffixes = [
        " - Make it happen!",
        " - You've got this!",
        " - Start today!",
        " - Your time is now!",
        " - Believe and achieve!",
        " - Make your mark!",
        " - Rise and shine!",
        " - Success awaits!",
    ]
    
    # Clean the original quote
    cleaned_quote = quote.strip().rstrip('.')
    
    # Transform negative phrases to positive
    transformations = {
        "can't": "can",
        "won't": "will",
        "don't": "do",
        "impossible": "possible with effort",
        "failure": "learning opportunity",
        "problem": "challenge",
        "difficult": "growth opportunity",
    }
    
    for negative, positive in transformations.items():
        cleaned_quote = cleaned_quote.replace(negative, positive)
    
    # Select random prefix and suffix
    import random
    prefix = random.choice(prefixes)
    suffix = random.choice(suffixes)
    
    return f"{prefix}{cleaned_quote}{suffix}"



# Helper functions
def clean_generated_text(text: str) -> str:
    """Clean up generated text"""
    # Remove incomplete sentences at the end
    sentences = re.split(r'[.!?]+', text)
    complete_sentences = []
    
    for sentence in sentences:
        sentence = sentence.strip()
        if sentence and len(sentence.split()) >= 3:  # At least 3 words
            complete_sentences.append(sentence)
    
    if complete_sentences:
        result = '. '.join(complete_sentences)
        if not result.endswith(('.', '!', '?')):
            result += '!'
        return result
    
    return text.strip()

def is_complete_sentence(text: str) -> bool:
    """Check if text appears to be a complete sentence"""
    words = text.split()
    return (
        len(words) >= 4 and  # At least 4 words
        text[0].isupper() and  # Starts with capital
        text.rstrip()[-1] in '.!?' and  # Ends with punctuation
        not text.endswith('...')  # Not incomplete
    )


@task
def generate_quote():
    api_url = 'https://api.api-ninjas.com/v1/quotes'
    try:
        response = requests.get(api_url, headers={'X-Api-Key': 'kJUyEXpBs9v6NcbZG1MgSA==0MJXl3iCoUKm8nsx'})
        if response.status_code == requests.codes.ok:
            return response.json()[0]['quote']
        else:
            print(f"API request failed with status: {response.status_code}")
            return None
    except Exception as e:
        print(f"Error fetching quote: {e}")
        return None


@task
def rephrase_quote_hybrid(quote: str) -> str:
    """Hybrid approach: AI + rules for best results"""
    if not quote:
        return "Your potential is limitless - unlock it today!"
    
    # First try the improved GPT-2
    ai_result = rephrase_quote_improved_gpt2(quote)
    
    # If AI result is good enough, use it
    if len(ai_result) > 20 and is_complete_sentence(ai_result) and "gpt" not in ai_result.lower():
        return ai_result
    
    # Otherwise, fall back to rule-based
    print("AI result not satisfactory, using rule-based approach")
    return rephrase_quote_rule_based(quote)

@task
def save_to_google_sheet(quote: str):
    creds_path = r"C:\Users\pc\Desktop\fun projects\Motivational_quote_gen\google-creds.json"
    
    if not os.path.exists(creds_path):
        raise FileNotFoundError(f"Credentials file not found at: {creds_path}")
    
    try:
        scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
        creds = ServiceAccountCredentials.from_json_keyfile_name(creds_path, scope)
        client = gspread.authorize(creds)
        
        sheet = client.open("Motivational quotes").sheet1
        from datetime import datetime
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sheet.append_row([timestamp, quote])
        print(f"Successfully saved quote to Google Sheets!")
        return True
        
    except Exception as e:
        print(f"Error saving to Google Sheets: {e}")
        # Save to local file as backup
        with open("motivational_quotes_backup.txt", "a", encoding="utf-8") as f:
            from datetime import datetime
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            f.write(f"{timestamp}: {quote}\n")
        print("Quote saved to local backup file instead.")
        return False

# --------------------------
# FLOW with different options
# --------------------------

@flow
def motivational_quote_flow():
    quote = generate_quote()
    print(f"Original quote: {quote}")
    
    if quote:
        new_quote = rephrase_quote_hybrid(quote)
        
        save_to_google_sheet(new_quote)
        
        print(f"\n" + "="*60)
        print(f"ORIGINAL: {quote}")
        print(f"MOTIVATIONAL: {new_quote}")
        print("="*60)
    else:
        print("Failed to generate quote. Please check your API connection.")

# --------------------------
# MAIN
# --------------------------
if __name__ == "__main__":
    motivational_quote_flow()